/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	quorumv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
)

const (
	// Member ports on the node: kind control-plane nodes already bind
	// 2379/2380 for their own etcd (ADR-0013).
	defaultClientPort = 12379
	defaultPeerPort   = 12380

	labelQuorum = "etcd-multicluster.managed.openshift.io/quorum"
	labelMember = "etcd-multicluster.managed.openshift.io/member"

	// podHashAnnotation carries a hash of the rendered pod spec; any drift
	// (image, ports, TLS refs, probes) triggers restart-in-place.
	podHashAnnotation = "etcd-multicluster.managed.openshift.io/pod-template-hash"

	// Mount points and binary paths inside the member pod (OpenShift
	// etcd image layout, #16: etcd, etcdctl and etcdutl at /usr/bin).
	caCertDir  = "/etc/etcd/tls/ca"
	serverCert = "/etc/etcd/tls/server"
	memberData = "/var/lib/etcd-member"
	etcdBin    = "/usr/bin/etcd"
	etcdctlBin = "/usr/bin/etcdctl"

	// dataWipedAnnotation steers the joiner's one-shot data-wipe init
	// container (#16): "false" only on the first pod created for a
	// QuorumMember, "true" on every later pod (restarts and image rolls
	// must keep the data). Read by the init container through the
	// downward API, so the wipe decision never enters the pod spec —
	// podTemplateHash stays stable across the join.
	dataWipedAnnotation = "etcd-multicluster.managed.openshift.io/data-wiped"
)

// QuorumMemberReconciler reconciles a QuorumMember object into a single
// bare hostNetwork Pod running the etcd member (ADR-0016).
type QuorumMemberReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder
}

// +kubebuilder:rbac:groups=etcd-multicluster.managed.openshift.io,resources=quorummembers,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=etcd-multicluster.managed.openshift.io,resources=quorummembers/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=etcd-multicluster.managed.openshift.io,resources=quorummembers/finalizers,verbs=update
// +kubebuilder:rbac:groups=core,resources=pods,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// Reconcile maintains exactly one member Pod per QuorumMember. Image drift
// is resolved by delete-and-recreate (restart-in-place: identity and data
// survive in the hostPath data dir; ADR-0017).
func (r *QuorumMemberReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx).WithValues("quorummember", req.NamespacedName)

	var member quorumv1alpha1.QuorumMember
	if err := r.Get(ctx, req.NamespacedName, &member); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	podKey := types.NamespacedName{Namespace: member.Namespace, Name: member.Spec.MemberName}
	var pod corev1.Pod
	err := r.Get(ctx, podKey, &pod)
	if err != nil {
		if client.IgnoreNotFound(err) != nil {
			return ctrl.Result{}, err
		}
		desired := memberPod(&member, member.Status.PodName != "")
		if err := controllerutil.SetControllerReference(&member, desired, r.Scheme); err != nil {
			return ctrl.Result{}, err
		}
		desired.Annotations[podHashAnnotation] = podTemplateHash(desired)
		if err := r.Create(ctx, desired); err != nil {
			log.Error(err, "Failed to create member Pod", "pod", podKey.Name)
			return ctrl.Result{}, err
		}
		r.record(&member, "Normal", "PodCreated", fmt.Sprintf("Created member pod %s", podKey.Name))
		log.Info("Created member Pod", "pod", podKey.Name, "image", member.Spec.Image)
		return ctrl.Result{}, nil
	}

	// Restart-in-place on any rendered-spec drift (image included): same
	// member identity (data dir), new operand/pod. Deleting the pod is
	// enough; the next reconcile recreates (ADR-0017).
	desired := memberPod(&member, member.Status.PodName != "")
	if pod.Annotations[podHashAnnotation] != podTemplateHash(desired) {
		if err := r.Delete(ctx, &pod); err != nil {
			log.Error(err, "Failed to delete member Pod for update", "pod", podKey.Name)
			return ctrl.Result{}, err
		}
		r.record(&member, "Normal", "PodRecreating",
			fmt.Sprintf("Deleted pod for spec update (image %s)", member.Spec.Image))
		log.Info("Deleted member Pod for spec update", "pod", podKey.Name, "image", member.Spec.Image)
		return ctrl.Result{}, nil
	}

	return r.updateStatus(ctx, &member, &pod)
}

// podTemplateHash fingerprints the rendered pod spec for drift detection.
func podTemplateHash(pod *corev1.Pod) string {
	b, err := json.Marshal(pod.Spec)
	if err != nil {
		// Marshal of a well-formed PodSpec cannot fail; fall back to a
		// constant so drift is still detected (hash never matches).
		return "unhashable"
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:8])
}

// record emits an event unless no recorder is configured (unit tests).
func (r *QuorumMemberReconciler) record(m *quorumv1alpha1.QuorumMember, t, reason, msg string) {
	if r.Recorder != nil {
		r.Recorder.Event(m, t, reason, msg)
	}
}

func podImage(pod *corev1.Pod) string {
	for i := range pod.Spec.Containers {
		if pod.Spec.Containers[i].Name == "etcd" {
			return pod.Spec.Containers[i].Image
		}
	}
	return ""
}

func podReady(pod *corev1.Pod) bool {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

func (r *QuorumMemberReconciler) updateStatus(ctx context.Context, member *quorumv1alpha1.QuorumMember, pod *corev1.Pod) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	ready := podReady(pod)
	conditionStatus, reason, message := metav1.ConditionTrue, "PodRunning", "Member pod is running and ready"
	switch {
	case pod.Status.Phase == corev1.PodPending:
		conditionStatus, reason, message = metav1.ConditionFalse, "PodPending", "Member pod is pending"
	case pod.Status.Phase == corev1.PodFailed:
		conditionStatus, reason, message = metav1.ConditionFalse, "PodFailed", "Member pod failed"
	case pod.Status.Phase == corev1.PodRunning && !ready:
		conditionStatus, reason, message = metav1.ConditionFalse, "PodNotReady", "Member pod is running but not ready"
	}

	status := quorumv1alpha1.QuorumMemberStatus{
		ObservedGeneration: member.Generation,
		PodName:            pod.Name,
		Image:              podImage(pod),
	}
	meta.SetStatusCondition(&status.Conditions, metav1.Condition{
		Type:               "PodRunning",
		Status:             conditionStatus,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: member.Generation,
	})

	if statusEqual(member.Status, status) {
		return ctrl.Result{}, nil
	}
	member.Status = status
	if err := r.Status().Update(ctx, member); err != nil {
		log.Error(err, "Failed to update QuorumMember status")
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

func statusEqual(a, b quorumv1alpha1.QuorumMemberStatus) bool {
	if a.PodName != b.PodName || a.Image != b.Image || a.ObservedGeneration != b.ObservedGeneration {
		return false
	}
	ca := meta.FindStatusCondition(a.Conditions, "PodRunning")
	cb := meta.FindStatusCondition(b.Conditions, "PodRunning")
	if ca == nil || cb == nil {
		return ca == cb
	}
	return ca.Status == cb.Status && ca.Reason == cb.Reason
}

// memberPod renders the desired member pod: bare (no workload controller —
// hostNetwork port binding rules out rolling creates), pinned to the node
// whose IP is the advertised address, mTLS on both listeners (ADR-0003).
// dataWiped tells the one-shot join wipe whether this member's data was
// already initialized (every pod after the first for this CR); it lands in
// an annotation read by the init container through the downward API, never
// in the pod spec, so the rendered spec — and with it podTemplateHash — is
// identical for every recreation.
func memberPod(m *quorumv1alpha1.QuorumMember, dataWiped bool) *corev1.Pod {
	clientPort := m.Spec.ClientPort
	if clientPort == 0 {
		clientPort = defaultClientPort
	}
	peerPort := m.Spec.PeerPort
	if peerPort == 0 {
		peerPort = defaultPeerPort
	}
	dataDir := m.Spec.DataDir
	if dataDir == "" {
		dataDir = fmt.Sprintf("/var/lib/etcd-quorum/%s/%s", m.Spec.QuorumName, m.Spec.MemberName)
	}

	peers := make([]string, 0, len(m.Spec.InitialCluster))
	for _, p := range m.Spec.InitialCluster {
		peers = append(peers, fmt.Sprintf("%s=%s", p.Name, p.PeerURL))
	}

	hostPathType := corev1.HostPathDirectoryOrCreate

	addr := m.Spec.AdvertisedAddress
	clusterState := m.Spec.InitialClusterState
	if clusterState == "" {
		clusterState = "new" // pre-existing CRs predate the field (ADR-0019)
	}
	etcdArgs := []string{
		fmt.Sprintf("--name=%s", m.Spec.MemberName),
		fmt.Sprintf("--data-dir=%s", memberData),
		fmt.Sprintf("--listen-client-urls=https://0.0.0.0:%d", clientPort),
		fmt.Sprintf("--advertise-client-urls=https://%s:%d", addr, clientPort),
		fmt.Sprintf("--listen-peer-urls=https://0.0.0.0:%d", peerPort),
		fmt.Sprintf("--initial-advertise-peer-urls=https://%s:%d", addr, peerPort),
		fmt.Sprintf("--initial-cluster=%s", strings.Join(peers, ",")),
		fmt.Sprintf("--initial-cluster-state=%s", clusterState),
		fmt.Sprintf("--initial-cluster-token=%s", m.Spec.InitialClusterToken),
		// etcd client mTLS (ADR-0003)
		fmt.Sprintf("--cert-file=%s/tls.crt", serverCert),
		fmt.Sprintf("--key-file=%s/tls.key", serverCert),
		fmt.Sprintf("--trusted-ca-file=%s/ca.crt", caCertDir),
		"--client-cert-auth=true",
		// etcd peer mTLS (ADR-0003); --peer-auto-tls prohibited
		fmt.Sprintf("--peer-cert-file=%s/tls.crt", serverCert),
		fmt.Sprintf("--peer-key-file=%s/tls.key", serverCert),
		fmt.Sprintf("--peer-trusted-ca-file=%s/ca.crt", caCertDir),
		"--peer-client-cert-auth=true",
	}

	wiped := "true"
	if !dataWiped {
		wiped = "false"
	}

	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      m.Spec.MemberName,
			Namespace: m.Namespace,
			Annotations: map[string]string{
				dataWipedAnnotation: wiped,
			},
			Labels: map[string]string{
				labelQuorum:                    m.Spec.QuorumName,
				labelMember:                    m.Spec.MemberName,
				"app.kubernetes.io/name":       "etcd-member",
				"app.kubernetes.io/managed-by": "quorum-member-operator",
			},
		},
		Spec: corev1.PodSpec{
			HostNetwork: true,
			DNSPolicy:   corev1.DNSClusterFirstWithHostNet,
			NodeSelector: map[string]string{
				"kubernetes.io/hostname": m.Spec.NodeName,
			},
			Tolerations: []corev1.Toleration{{
				Key:      "node-role.kubernetes.io/control-plane",
				Operator: corev1.TolerationOpExists,
				Effect:   corev1.TaintEffectNoSchedule,
			}},
			InitContainers: joinWipeInitContainers(m.Spec.Image, clusterState),
			Volumes: []corev1.Volume{
				{
					Name: "ca",
					VolumeSource: corev1.VolumeSource{
						Secret: &corev1.SecretVolumeSource{
							SecretName: m.Spec.TLS.CASecretName,
							Items: []corev1.KeyToPath{
								{Key: "ca.crt", Path: "ca.crt"},
							},
						},
					},
				},
				{
					Name: "server",
					VolumeSource: corev1.VolumeSource{
						Secret: &corev1.SecretVolumeSource{
							SecretName: m.Spec.TLS.CertSecretName,
							Items: []corev1.KeyToPath{
								{Key: "tls.crt", Path: "tls.crt"},
								{Key: "tls.key", Path: "tls.key"},
							},
						},
					},
				},
				{
					Name: "data",
					VolumeSource: corev1.VolumeSource{
						HostPath: &corev1.HostPathVolumeSource{
							Path: dataDir,
							Type: &hostPathType,
						},
					},
				},
			},
			Containers: []corev1.Container{{
				Name:    "etcd",
				Image:   m.Spec.Image,
				Command: []string{etcdBin},
				Args:    etcdArgs,
				Env: []corev1.EnvVar{
					{Name: "ETCDCTL_API", Value: "3"},
				},
				VolumeMounts: []corev1.VolumeMount{
					{Name: "ca", MountPath: caCertDir, ReadOnly: true},
					{Name: "server", MountPath: serverCert, ReadOnly: true},
					{Name: "data", MountPath: memberData},
				},
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("100m"),
						corev1.ResourceMemory: resource.MustParse("256Mi"),
					},
				},
				ReadinessProbe: &corev1.Probe{
					ProbeHandler: corev1.ProbeHandler{
						Exec: &corev1.ExecAction{
							Command: []string{
								etcdctlBin,
								// Probe the advertised address: the member
								// cert covers the node IP (its SAN), which
								// every peer and client uses — 127.0.0.1
								// is not necessarily in the SANs.
								fmt.Sprintf("--endpoints=https://%s:%d", addr, clientPort),
								fmt.Sprintf("--cacert=%s/ca.crt", caCertDir),
								fmt.Sprintf("--cert=%s/tls.crt", serverCert),
								fmt.Sprintf("--key=%s/tls.key", serverCert),
								"endpoint", "health",
							},
						},
					},
					PeriodSeconds: 5,
					// The OpenShift etcd image's etcdctl runs under the
					// strict-FIPS Go runtime; a TLS handshake plus the
					// linearized health read can exceed the probe's 1s
					// default on the member's 100m CPU request (#16).
					TimeoutSeconds: 5,
				},
			}},
		},
	}
}

// joinWipeInitContainers renders the one-shot stale-data wipe for
// joining members (#16; it replaces the busybox cleaner pod the control
// operator used to schedule on the data planes, closing that #4 shape).
// A joining member must not boot onto data left behind by a previous
// membership: etcd ignores the --initial-* flags whenever a data dir
// exists and would resume a dead member ID instead of joining the live
// cluster (ADR-0019). The wipe runs as an init container of the member
// pod on the operand image itself — the OpenShift etcd image ships sh
// and find and runs as root — so no separate image enters the supply
// chain. Whether the wipe fires is decided by the dataWipedAnnotation
// through the downward API (see memberPod): only the first pod created
// for the QuorumMember wipes; restarts, image rolls and node reboots
// of an initialized member keep its data.
func joinWipeInitContainers(image, clusterState string) []corev1.Container {
	if clusterState != "existing" {
		// Founding members bootstrap a fresh cluster onto empty data;
		// their data dir must never be wiped.
		return nil
	}
	cmd := `if [ "${MEMBER_DATA_WIPED}" = "true" ]; then` +
		` echo "member data already initialized; keeping ${MEMBER_DATA_DIR}";` +
		` else find "${MEMBER_DATA_DIR}" -mindepth 1 -delete` +
		` && echo "wiped stale member data in ${MEMBER_DATA_DIR}"; fi`
	return []corev1.Container{{
		Name:    "wipe-stale-data",
		Image:   image,
		Command: []string{"/usr/bin/sh", "-ec", cmd},
		Env: []corev1.EnvVar{
			{Name: "MEMBER_DATA_DIR", Value: memberData},
			{
				Name: "MEMBER_DATA_WIPED",
				ValueFrom: &corev1.EnvVarSource{
					FieldRef: &corev1.ObjectFieldSelector{
						FieldPath: fmt.Sprintf("metadata.annotations['%s']", dataWipedAnnotation),
					},
				},
			},
		},
		VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: memberData}},
		Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("10m"),
				corev1.ResourceMemory: resource.MustParse("32Mi"),
			},
		},
	}}
}

// SetupWithManager sets up the controller with the Manager.
func (r *QuorumMemberReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorderFor("quorummember-controller")
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&quorumv1alpha1.QuorumMember{}).
		Owns(&corev1.Pod{}).
		Named("quorummember").
		Complete(r)
}

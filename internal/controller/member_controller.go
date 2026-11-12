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
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
)

const (
	// Member pod ports: the member runs in the pod network, so its
	// listeners cannot collide with a node's own etcd. The ports etcd
	// advertises are the NodePorts the plane's API server assigns to the
	// member's Service (ADR-0030).
	defaultClientPort = 2379
	defaultPeerPort   = 2380

	labelCluster = "etcd-multicluster.managed.openshift.io/cluster"
	labelMember  = "etcd-multicluster.managed.openshift.io/member"

	// zoneLabel is the well-known node label spec.zone is matched against
	// (#8): the pod's nodeSelector carries it so the scheduler, and on
	// Auto Mode Karpenter, place the member in its assigned zone.
	zoneLabel = "topology.kubernetes.io/zone"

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

	// dataClaimName is the claim template honored today: it is the only
	// claim the member pod mounts. A wal claim is reserved (#15) and a
	// member without any template uses the hostPath default.
	dataClaimName = "data"

	// dataWipedAnnotation steers the joiner's one-shot data-wipe init
	// container (#16): "false" only on the first pod created for a
	// Member, "true" on every later pod (restarts and image rolls
	// must keep the data). Read by the init container through the
	// downward API, so the wipe decision never enters the pod spec —
	// podTemplateHash stays stable across the join.
	dataWipedAnnotation = "etcd-multicluster.managed.openshift.io/data-wiped"

	// requeueAwaitingBootstrap bounds how long a Member waits for the
	// control operator to project its initialCluster (the spec update
	// also triggers a watch event; this is the safety net).
	requeueAwaitingBootstrap = 10 * time.Second
)

// MemberReconciler reconciles a Member object into one pod-network Pod
// running the etcd member plus the NodePort Service that publishes it on
// the plane's nodes (ADR-0030).
type MemberReconciler struct {
	client.Client
	// APIReader bypasses the informer cache for freshest-truth reads on
	// a status-write conflict retry.
	APIReader client.Reader
	Scheme    *runtime.Scheme
	Recorder  record.EventRecorder

	// CleanupNamespace is where member-data cleaner pods run: the
	// operator's own namespace, since the Member's namespace is terminating
	// by the time its data is cleaned. Empty means the Member's namespace.
	CleanupNamespace string
}

// +kubebuilder:rbac:groups=etcd-multicluster.managed.openshift.io,resources=members,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=etcd-multicluster.managed.openshift.io,resources=members/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=etcd-multicluster.managed.openshift.io,resources=members/finalizers,verbs=update
// +kubebuilder:rbac:groups=core,resources=pods,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core,resources=services,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core,resources=persistentvolumeclaims,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups=core,resources=nodes,verbs=get;list;watch
// The recorder used here is client-go's EventRecorder, which writes core
// v1 Events (POST /api/v1/namespaces/<ns>/events) — not events.k8s.io.
// Granting events.k8s.io left every event denied in the member namespace.
// +kubebuilder:rbac:groups=core,resources=events,verbs=create;patch

// Reconcile maintains exactly one member Service, the member's data claims
// (when it is PVC-backed) and one member Pod per Member (ADR-0030). The
// Service is created first: leaving nodePort unset makes the plane's API
// server assign the ports the member advertises, synchronously, and they
// are published in status. The pod renders only after the ports are known
// and the bootstrap configuration (spec.initialCluster) has been projected
// by the control operator — without it etcd cannot start. Image drift is
// resolved by delete-and-recreate (restart-in-place: identity and data
// survive in the hostPath data dir or the data claim; ADR-0017).
func (r *MemberReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx).WithValues("member", req.NamespacedName)

	var member memberv1alpha1.Member
	if err := r.Get(ctx, req.NamespacedName, &member); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// A deleted Member stops its pod, removes its Service and wipes its
	// data before it goes (finalize); it never recreates them.
	if !member.DeletionTimestamp.IsZero() {
		if !controllerutil.ContainsFinalizer(&member, dataCleanupFinalizer) {
			return ctrl.Result{}, nil
		}
		return r.finalize(ctx, &member)
	}
	if controllerutil.AddFinalizer(&member, dataCleanupFinalizer) {
		if err := r.Update(ctx, &member); err != nil {
			return ctrl.Result{}, err
		}
	}

	// 1. The Service first: it is what makes the member reachable at the
	// advertised node:NodePort, and its ports must exist before the pod's
	// flags can name them.
	svc, err := r.ensureService(ctx, &member)
	if err != nil {
		log.Error(err, "Failed to ensure member Service")
		return ctrl.Result{}, err
	}
	clientNodePort, peerNodePort := serviceNodePorts(svc)
	if clientNodePort == 0 || peerNodePort == 0 {
		// NodePort assignment is synchronous at create; a zero here means
		// the object was not fully read back yet. Retry shortly.
		return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
	}

	podKey := types.NamespacedName{Namespace: member.Namespace, Name: member.Spec.MemberName}
	var pod corev1.Pod
	err = r.Get(ctx, podKey, &pod)
	if err != nil && client.IgnoreNotFound(err) != nil {
		return ctrl.Result{}, err
	}
	podExists := err == nil

	// 2. The data claims, for a PVC-backed member: the pod mounts them, so
	// they must exist first. A hostPath member has none and skips this.
	if err := r.ensurePVCs(ctx, &member); err != nil {
		log.Error(err, "Failed to ensure member PVCs")
		return ctrl.Result{}, err
	}

	// 3. No bootstrap configuration yet: the member must not start. The
	// control operator withholds initialCluster until every member of the
	// quorum has published its NodePorts; wait rather than error.
	if len(member.Spec.InitialCluster) == 0 {
		if podExists && pod.DeletionTimestamp.IsZero() {
			if err := r.Delete(ctx, &pod); err != nil {
				return ctrl.Result{}, err
			}
			log.Info("Deleted member Pod until bootstrap configuration arrives", "pod", podKey.Name)
		}
		r.record(&member, "Normal", "AwaitingInitialCluster",
			"Service published; waiting for the quorum's bootstrap configuration")
		res, err := r.updateStatus(ctx, &member, nil, clientNodePort, peerNodePort)
		if err != nil {
			return res, err
		}
		res.RequeueAfter = requeueAwaitingBootstrap
		return res, nil
	}

	// 4. The member pod, pinned to its node for a hostPath member (the data
	// dir requires it) and free to reschedule for a PVC-backed one,
	// advertising the NodePorts the Service was assigned.
	if !podExists {
		desired := memberPod(&member, member.Status.PodName != "", clientNodePort, peerNodePort)
		if err := controllerutil.SetControllerReference(&member, desired, r.Scheme); err != nil {
			return ctrl.Result{}, err
		}
		desired.Annotations[podHashAnnotation] = podTemplateHash(desired)
		if err := r.Create(ctx, desired); err != nil {
			log.Error(err, "Failed to create member Pod", "pod", podKey.Name)
			return ctrl.Result{}, err
		}
		r.record(&member, "Normal", "PodCreated", fmt.Sprintf("Created member pod %s", podKey.Name))
		log.Info("Created member Pod", "pod", podKey.Name, "image", member.Spec.Image,
			"clientNodePort", clientNodePort, "peerNodePort", peerNodePort)
		return r.updateStatus(ctx, &member, desired, clientNodePort, peerNodePort)
	}

	// Restart-in-place on any rendered-spec drift (image included): same
	// member identity (data dir), new operand/pod. Deleting the pod is
	// enough; the next reconcile recreates (ADR-0017).
	desired := memberPod(&member, member.Status.PodName != "", clientNodePort, peerNodePort)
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

	return r.updateStatus(ctx, &member, &pod, clientNodePort, peerNodePort)
}

// memberLabels are the labels shared by the member pod and its Service
// selector.
func memberLabels(m *memberv1alpha1.Member) map[string]string {
	return map[string]string{
		labelCluster:                   m.Spec.QuorumName,
		labelMember:                    m.Spec.MemberName,
		"app.kubernetes.io/name":       "etcd-member",
		"app.kubernetes.io/managed-by": "etcd-multicluster-member-operator",
	}
}

// memberPodPorts are the ports etcd listens on inside the pod.
func memberPodPorts(m *memberv1alpha1.Member) (client, peer int32) {
	client, peer = m.Spec.ClientPort, m.Spec.PeerPort
	if client == 0 {
		client = defaultClientPort
	}
	if peer == 0 {
		peer = defaultPeerPort
	}
	return client, peer
}

// memberService renders the per-member NodePort Service. Both ports leave
// nodePort unset, so the plane's API server assigns from its
// --service-node-port-range.
//
// The traffic policy is Cluster for every member, whatever the backing
// (ADR-0032 D6). A quorum may span Dataplanes with different
// backings — one hostPath, another carrying a volume template — so the
// peer path must behave identically for every member. Cluster keeps the
// advertisement "any live node in the plane", which is required for an
// unpinned PVC-backed member, and keeps the peer path uniform across
// backings. Its cost is that kube-proxy SNATs peer
// connections reached via a non-hosting node, rewriting the source to a
// masquerade address; etcd's peer listener matches the client
// certificate's SANs against that source, which no certificate can
// satisfy. The member operator therefore renders
// --peer-skip-client-san-verification for every peer listener (see
// memberPod); CA-chain client-cert authentication (ADR-0003) still gates
// it. Local would preserve the source but pins reachability to the pod's
// node, which is exactly the coupling Cluster removes, so it is not used.
//
// publishNotReadyAddresses is required for bootstrap either way: the
// member cannot become Ready (or reach its peers) until that NodePort
// answers, so endpoints must be published before the member is Ready
// (ADR-0030).
func memberService(m *memberv1alpha1.Member) *corev1.Service {
	clientPort, peerPort := memberPodPorts(m)
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      m.Spec.MemberName,
			Namespace: m.Namespace,
			Labels:    memberLabels(m),
		},
		Spec: corev1.ServiceSpec{
			Type:                     corev1.ServiceTypeNodePort,
			ExternalTrafficPolicy:    corev1.ServiceExternalTrafficPolicyCluster,
			PublishNotReadyAddresses: true,
			Selector:                 memberLabels(m),
			Ports: []corev1.ServicePort{
				{
					Name:       "client",
					Protocol:   corev1.ProtocolTCP,
					Port:       clientPort,
					TargetPort: intstr.FromInt32(clientPort),
				},
				{
					Name:       "peer",
					Protocol:   corev1.ProtocolTCP,
					Port:       peerPort,
					TargetPort: intstr.FromInt32(peerPort),
				},
			},
		},
	}
}

// ensureService creates the member Service or adopts the existing one.
// Adoption never reassigns ports: the NodePort the API server handed out
// at creation is the member's advertised port for the life of the
// Service, so it is copied across while the rest of the shape is
// reconciled.
func (r *MemberReconciler) ensureService(ctx context.Context, m *memberv1alpha1.Member) (*corev1.Service, error) {
	desired := memberService(m)
	if err := controllerutil.SetControllerReference(m, desired, r.Scheme); err != nil {
		return nil, err
	}
	var svc corev1.Service
	err := r.Get(ctx, client.ObjectKeyFromObject(desired), &svc)
	if apierrors.IsNotFound(err) {
		if err := r.Create(ctx, desired); err != nil {
			return nil, err
		}
		return desired, nil
	}
	if err != nil {
		return nil, err
	}
	wanted := desired.DeepCopy()
	for i := range wanted.Spec.Ports {
		for _, p := range svc.Spec.Ports {
			if p.Name == wanted.Spec.Ports[i].Name {
				wanted.Spec.Ports[i].NodePort = p.NodePort
			}
		}
	}
	if equality.Semantic.DeepEqual(svc.Spec, wanted.Spec) && equality.Semantic.DeepEqual(svc.Labels, wanted.Labels) {
		return &svc, nil
	}
	svc.Spec = wanted.Spec
	svc.Labels = wanted.Labels
	if err := r.Update(ctx, &svc); err != nil {
		return nil, err
	}
	return &svc, nil
}

// memberPVCBacked reports whether the member runs on PVCs. The backing is
// declarative — presence of volumeClaimTemplates in the spec, never
// inferred from live cluster state — and immutable for the life of the
// member: control copies the templates in at creation and keeps them.
func memberPVCBacked(m *memberv1alpha1.Member) bool {
	return len(m.Spec.VolumeClaimTemplates) > 0
}

// pvcName is a member's claim name for one of its claim templates:
// <memberName>-<claimName>, the statefulset convention.
func pvcName(m *memberv1alpha1.Member, claimName string) string {
	return m.Spec.MemberName + "-" + claimName
}

// ensurePVCs creates one claim per volumeClaimTemplate, named
// <memberName>-<claimName>, labelled like the member pod and owned by the
// Member so it goes when the Member does (the cleanup finalizer also
// deletes it explicitly). An existing claim is verified by presence only:
// its spec is immutable once bound and its storage is the member's data,
// so this never rewrites it — create-or-verify, never mutate. A hostPath
// member has no templates and this is a no-op.
func (r *MemberReconciler) ensurePVCs(ctx context.Context, m *memberv1alpha1.Member) error {
	for i := range m.Spec.VolumeClaimTemplates {
		tmpl := &m.Spec.VolumeClaimTemplates[i]
		if tmpl.Spec == nil {
			return fmt.Errorf("volume claim template %q has no spec", tmpl.Name)
		}
		desired := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      pvcName(m, tmpl.Name),
				Namespace: m.Namespace,
				Labels:    memberLabels(m),
			},
			Spec: *tmpl.Spec.DeepCopy(),
		}
		if err := controllerutil.SetControllerReference(m, desired, r.Scheme); err != nil {
			return err
		}
		var existing corev1.PersistentVolumeClaim
		err := r.Get(ctx, client.ObjectKeyFromObject(desired), &existing)
		if apierrors.IsNotFound(err) {
			if err := r.Create(ctx, desired); err != nil && !apierrors.IsAlreadyExists(err) {
				return err
			}
			continue
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// serviceNodePorts reads the assigned client and peer NodePorts.
func serviceNodePorts(svc *corev1.Service) (client, peer int32) {
	for _, p := range svc.Spec.Ports {
		switch p.Name {
		case "client":
			client = p.NodePort
		case "peer":
			peer = p.NodePort
		}
	}
	return client, peer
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
func (r *MemberReconciler) record(m *memberv1alpha1.Member, t, reason, msg string) {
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

func (r *MemberReconciler) updateStatus(ctx context.Context, member *memberv1alpha1.Member,
	pod *corev1.Pod, clientNodePort, peerNodePort int32) (ctrl.Result, error) {

	conditionStatus, reason, message := metav1.ConditionTrue, "PodRunning", "Member pod is running and ready"
	switch {
	case pod == nil:
		conditionStatus, reason, message = metav1.ConditionFalse, "AwaitingInitialCluster",
			"Waiting for the quorum's bootstrap configuration"
	case pod.Status.Phase == "":
		conditionStatus, reason, message = metav1.ConditionFalse, "PodStarting",
			"Member pod has been created"
	case pod.Status.Phase == corev1.PodPending:
		conditionStatus, reason, message = metav1.ConditionFalse, "PodPending", "Member pod is pending"
	case pod.Status.Phase == corev1.PodFailed:
		conditionStatus, reason, message = metav1.ConditionFalse, "PodFailed", "Member pod failed"
	case pod.Status.Phase == corev1.PodRunning && !podReady(pod):
		conditionStatus, reason, message = metav1.ConditionFalse, "PodNotReady", "Member pod is running but not ready"
	}

	status := memberv1alpha1.MemberStatus{
		ObservedGeneration: member.Generation,
		ClientNodePort:     clientNodePort,
		PeerNodePort:       peerNodePort,
	}
	if pod != nil {
		status.PodName = pod.Name
		status.Image = podImage(pod)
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
	if err := r.persistStatus(ctx, member); err != nil {
		logf.FromContext(ctx).Error(err, "Failed to update Member status")
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

// persistStatus writes the Member status, retrying on conflict against a
// fresh copy so a concurrent status write cannot discard the ports.
func (r *MemberReconciler) persistStatus(ctx context.Context, member *memberv1alpha1.Member) error {
	want := member.Status.DeepCopy()
	first := true
	return retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		if !first {
			var live memberv1alpha1.Member
			if err := r.freshReader().Get(ctx, client.ObjectKeyFromObject(member), &live); err != nil {
				return err
			}
			if equality.Semantic.DeepEqual(live.Status, *want) {
				*member = live
				return nil // the server already holds exactly this status
			}
			live.Status = *want.DeepCopy()
			*member = live
		}
		first = false
		return r.Status().Update(ctx, member)
	})
}

// freshReader returns the uncached API reader when the manager provided
// one, so a conflict retry never re-reads the stale informer copy that
// caused the conflict.
func (r *MemberReconciler) freshReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func statusEqual(a, b memberv1alpha1.MemberStatus) bool {
	if a.PodName != b.PodName || a.Image != b.Image || a.ObservedGeneration != b.ObservedGeneration ||
		a.ClientNodePort != b.ClientNodePort || a.PeerNodePort != b.PeerNodePort {
		return false
	}
	ca := meta.FindStatusCondition(a.Conditions, "PodRunning")
	cb := meta.FindStatusCondition(b.Conditions, "PodRunning")
	if ca == nil || cb == nil {
		return ca == cb
	}
	return ca.Status == cb.Status && ca.Reason == cb.Reason
}

// memberPod renders the desired member pod: bare (no workload controller),
// pod-network, mTLS on both listeners (ADR-0003), with the standard
// behind-NAT listen/advertise split — etcd listens on the pod ports and
// advertises the NodePorts its Service was assigned (ADR-0030). A hostPath
// member is pinned to the node whose IP is the advertised address and whose
// disk holds its data; a PVC-backed member mounts its data claim instead
// and is left unpinned, since the claim, not the node, holds the data
// (ADR-0032). Either way etcd's --data-dir is the in-pod memberData path.
// dataWiped tells the one-shot join wipe whether this member's data was
// already initialized (every pod after the first for this CR); it lands in
// an annotation read by the init container through the downward API, never
// in the pod spec, so the rendered spec — and with it podTemplateHash — is
// identical for every recreation.
func memberPod(m *memberv1alpha1.Member, dataWiped bool, clientNodePort, peerNodePort int32) *corev1.Pod {
	clientPort, peerPort := memberPodPorts(m)

	// The backing decides the data volume and the node pin, from the spec
	// alone (ADR-0032). A PVC-backed member mounts its data claim at
	// memberData and is free to reschedule; spec.dataDir is a host path and
	// is ignored there (B2). A hostPath member keeps the node-local dir and
	// the pin that keeps its data on that node.
	dataVolume := corev1.Volume{Name: "data"}
	var nodeSelector map[string]string
	if memberPVCBacked(m) {
		dataVolume.VolumeSource = corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
				ClaimName: pvcName(m, dataClaimName),
			},
		}
		if m.Spec.Zone != "" {
			nodeSelector = map[string]string{zoneLabel: m.Spec.Zone}
		}
	} else {
		dataDir := m.Spec.DataDir
		if dataDir == "" {
			dataDir = memberv1alpha1.DefaultDataDir(m.Spec.QuorumName, m.Spec.MemberName)
		}
		hostPathType := corev1.HostPathDirectoryOrCreate
		dataVolume.VolumeSource = corev1.VolumeSource{
			HostPath: &corev1.HostPathVolumeSource{
				Path: dataDir,
				Type: &hostPathType,
			},
		}
		nodeSelector = map[string]string{"kubernetes.io/hostname": m.Spec.NodeName}
		if m.Spec.Zone != "" {
			nodeSelector[zoneLabel] = m.Spec.Zone
		}
	}

	peers := make([]string, 0, len(m.Spec.InitialCluster))
	for _, p := range m.Spec.InitialCluster {
		peers = append(peers, fmt.Sprintf("%s=%s", p.Name, p.PeerURL))
	}

	addr := m.Spec.AdvertisedAddress
	clusterState := m.Spec.InitialClusterState
	if clusterState == "" {
		clusterState = "new" // pre-existing CRs predate the field (ADR-0019)
	}
	etcdArgs := []string{
		fmt.Sprintf("--name=%s", m.Spec.MemberName),
		fmt.Sprintf("--data-dir=%s", memberData),
		fmt.Sprintf("--listen-client-urls=https://0.0.0.0:%d", clientPort),
		fmt.Sprintf("--advertise-client-urls=https://%s:%d", addr, clientNodePort),
		fmt.Sprintf("--listen-peer-urls=https://0.0.0.0:%d", peerPort),
		fmt.Sprintf("--initial-advertise-peer-urls=https://%s:%d", addr, peerNodePort),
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
		// The member Service uses externalTrafficPolicy Cluster for every
		// backing, so kube-proxy SNATs peer connections reached through a
		// non-hosting node and etcd's peer listener would match the client
		// certificate's SANs against the masquerade address, failing every
		// handshake (ADR-0032 D6). Skip only that SAN-vs-source
		// check: the trusted CA and --peer-client-cert-auth still gate the
		// peer listener (ADR-0003).
		"--peer-skip-client-san-verification=true",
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
			Labels: memberLabels(m),
		},
		Spec: corev1.PodSpec{
			DNSPolicy:      corev1.DNSClusterFirst,
			NodeSelector:   nodeSelector,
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
				dataVolume,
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
								fmt.Sprintf("--endpoints=https://%s:%d", addr, clientNodePort),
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
// for the Member wipes; restarts, image rolls and node reboots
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
func (r *MemberReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorderFor("member-controller")
	}
	if r.APIReader == nil {
		r.APIReader = mgr.GetAPIReader()
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&memberv1alpha1.Member{}).
		Owns(&corev1.Pod{}).
		Owns(&corev1.Service{}).
		Owns(&corev1.PersistentVolumeClaim{}).
		Named("member").
		Complete(r)
}

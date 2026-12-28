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
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-member-operator/pkg/effectiveconfig"
	"github.com/openshift/etcd-multicluster-member-operator/pkg/etcdbinary"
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

	// hostnameLabel is the well-known node label a member is pinned or
	// attracted to by its adopted node name.
	hostnameLabel = "kubernetes.io/hostname"

	// osLabel and archLabel are the well-known node labels the verified
	// architectures restriction matches against (#15): kubernetes.io/os —
	// always linux, the OS the control operator's image+arguments probe
	// verified — and kubernetes.io/arch, the GOARCH values
	// spec.verifiedArchitectures names.
	osLabel   = "kubernetes.io/os"
	archLabel = "kubernetes.io/arch"

	// podHashAnnotation carries a hash of the rendered pod spec. Drift
	// between it and the live pod is REPORTED (PodTemplateStale) and
	// resolved by the control operator's coordinated drift roll, never by
	// an uncoordinated restart; a missing pod is recreated from the
	// current template (#48, ADR-0042).
	podHashAnnotation = "etcd-multicluster.managed.openshift.io/pod-template-hash"

	// Mount points inside the member pod (OpenShift etcd image layout,
	// #16). The etcd, etcdctl, etcdutl, curl and sh paths live in
	// pkg/etcdbinary, the shared binary contract.
	caCertDir  = "/etc/etcd/tls/ca"
	serverCert = "/etc/etcd/tls/server"
	memberData = "/var/lib/etcd-member"

	// restoreDir is where a restoring member pod mounts the restore
	// Secret (#6, ADR-0055): a read-only, optional volume whose url file
	// carries the HTTPS URL of the snapshot. Optional, because the control
	// operator deletes the Secret once the restore has succeeded — a
	// restart then finds the restored data and never mounts a file.
	restoreDir = "/etc/etcd/restore"

	// restoreVolumeName is the pod volume mounting the restore Secret.
	restoreVolumeName = "restore"

	// restoreExpectedEnv tells the gate a snapshot restore was configured
	// (#6): RESTORE_EXPECTED=true, set on the etcd container of a Member
	// with spec.restore. restoreExpectedTrue is its value.
	restoreExpectedEnv  = "RESTORE_EXPECTED"
	restoreExpectedTrue = "true"

	// etcdContainer is the member pod's operand container, and the $0 its
	// gate script runs under.
	etcdContainer = "etcd"

	// etcdVersionContainer is the first init container of every member
	// pod: it measures the operand's etcd version (the pod-start stamp,
	// #44).
	etcdVersionContainer = "etcd-version"

	// dataClaimName is the claim template honored today: it is the only
	// claim the member pod mounts. A wal claim is reserved (#15) and a
	// member without any template uses the hostPath default.
	dataClaimName = "data"

	// dataWipedAnnotation steers the member's one-shot data-wipe init
	// container (#16, #4): "false" only on the first pod created for a
	// Member, "true" on every later pod (restarts and image rolls
	// must keep the data). Read by the init container through the
	// downward API, so the wipe decision never enters the pod spec —
	// podTemplateHash stays stable across the first start.
	dataWipedAnnotation = "etcd-multicluster.managed.openshift.io/data-wiped"

	// memberUIDAnnotation carries the Member's UID to the data wipe through
	// the downward API. The wipe leaves the UID as a marker in the data dir,
	// so a pod whose init container runs again — a node reboot recreates the
	// pod sandbox and re-runs init containers while the annotation above
	// still says "false" — recognises data it initialised and keeps it.
	memberUIDAnnotation = "etcd-multicluster.managed.openshift.io/member-uid"

	// wipeMarker is the file the data wipe leaves in the data dir.
	wipeMarker = ".member-uid"

	// dataWipeContainer is the second init container of every member pod:
	// the member-scoped stale-data wipe (dataWipeInitContainer).
	dataWipeContainer = "wipe-stale-data"

	// bootstrapDir is where the pod mounts the bootstrap ConfigMap (see
	// bootstrapConfigMap): the gate that starts etcd reads the adopted
	// address and the address-bearing flags from it.
	bootstrapDir = "/etc/etcd/bootstrap"

	// conditionPodRunning reports whether the member pod is running and
	// ready; its reason distinguishes pending, failed, not-ready and
	// waiting-on-control states.
	conditionPodRunning = "PodRunning"

	// Reasons of the PodRunning condition while the member is waiting on the
	// control operator rather than on the pod.
	reasonAwaitingBootstrap   = "AwaitingBootstrap"
	reasonAwaitingReadvertise = "AwaitingReadvertise"

	// conditionPodTemplateStale reports that the rendered pod template no
	// longer matches the live pod (#48, ADR-0042). The pod keeps serving;
	// the control operator's coordinated drift roll restarts it, and the
	// condition clears once the rendered and live specs match again.
	conditionPodTemplateStale = "PodTemplateStale"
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
}

// +kubebuilder:rbac:groups=etcd-multicluster.managed.openshift.io,resources=members,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=etcd-multicluster.managed.openshift.io,resources=members/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=etcd-multicluster.managed.openshift.io,resources=members/finalizers,verbs=update
// +kubebuilder:rbac:groups=core,resources=pods,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core,resources=services,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core,resources=configmaps,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core,resources=persistentvolumeclaims,verbs=get;list;watch;create;update;patch;delete
// The recorder used here is client-go's EventRecorder, which writes core
// v1 Events (POST /api/v1/namespaces/<ns>/events) — not events.k8s.io.
// Granting events.k8s.io left every event denied in the member namespace.
// +kubebuilder:rbac:groups=core,resources=events,verbs=create;patch

// Reconcile maintains exactly one member Service, the member's data claims
// (when it is PVC-backed), the bootstrap ConfigMap and one member Pod per
// Member (ADR-0030, ADR-0036). The Service is created first: leaving nodePort
// unset makes the plane's API server assign the ports the member advertises,
// synchronously, and they are published in status.
//
// The pod is created as soon as the ports are known, BEFORE the member has an
// address: the scheduler (and on Auto Mode Karpenter) places it, and the node
// it lands on is what the control operator adopts as the advertised address
// (status.nodeName / status.nodeIP -> spec.advertisement.nodeName / .address).
// etcd does not start until the bootstrap ConfigMap carries an address equal
// to the pod's own node IP (see gateScript), so the pod waits — it does not
// crash — for the first adoption and for every re-adoption after a move.
// Rendered-spec drift is reported, never restarted here: a drifted pod keeps
// serving until the control operator's coordinated drift roll deletes it, and
// a MISSING pod is recreated from the current template — identity and data
// survive in the hostPath data dir or the data claim (#48, replacing
// ADR-0017's uncoordinated restart-in-place; ADR-0042).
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

	// A paused Member (#21, ADR-0052): reconciliation halts entirely so a
	// human recovery runbook can act on the survivor's data and pod
	// without this operator undoing the work. Nothing below runs: no
	// Service, PVC, bootstrap ConfigMap or Pod is created, deleted or
	// mutated. Deletion is exempt — the finalizer path above runs first —
	// so pausing can never wedge a Member's removal; only the Paused
	// condition is written (reconcilePaused).
	if member.Annotations[memberv1alpha1.AnnotationPaused] == "true" {
		return r.reconcilePaused(ctx, &member)
	}

	// Fail closed on a spec the renderer cannot launch (#15): nothing is
	// created below — no Service, PVC, ConfigMap or Pod. The error requeues
	// with backoff; the event says why (validateRenderableSpec).
	if err := r.validateRenderableSpec(&member); err != nil {
		return ctrl.Result{}, err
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
	// they must exist first. A hostPath member has none and skips this. A
	// claim retained for this member is adopted, and the UID of the Member
	// that retained it comes back for the pod (#56); its retention
	// annotations stay until the pod exists (clearRetainedPVCAnnotations).
	retainedFromUID, err := r.ensurePVCs(ctx, &member)
	if err != nil {
		log.Error(err, "Failed to ensure member PVCs")
		return ctrl.Result{}, err
	}

	// 3. The bootstrap ConfigMap the pod mounts. It is empty until the
	// control operator has adopted the member's address and projected the
	// bootstrap list; the pod's gate then lets etcd start.
	if err := r.ensureBootstrapConfigMap(ctx, &member, clientNodePort, peerNodePort); err != nil {
		log.Error(err, "Failed to ensure member bootstrap ConfigMap")
		return ctrl.Result{}, err
	}

	// A pod under the member's name that this Member does not CONTROL (#15)
	// is never credited, adopted, replaced or deleted: its status is not this
	// member's, its existence does not clear the retained claims' markers,
	// and nothing is recreated over it. The member reports the unknown
	// ownership and waits — a previous incarnation's pod goes with its
	// owner (garbage collection), anything else needs a human.
	if podExists && !podControlledBy(&pod, &member) {
		return r.reportUnownedPod(ctx, &member, &pod, clientNodePort, peerNodePort)
	}

	// 4. The member pod. A hostPath member is pinned to its adopted node (the
	// data dir requires it), a PVC-backed one only prefers it, and neither is
	// pinned before an address exists.
	if !podExists {
		desired := memberPod(&member, member.Status.PodName != "", clientNodePort, retainedFromUID)
		if err := controllerutil.SetControllerReference(&member, desired, r.Scheme); err != nil {
			return ctrl.Result{}, err
		}
		desired.Annotations[podHashAnnotation] = podTemplateHash(desired)
		if err := r.Create(ctx, desired); err != nil {
			log.Error(err, "Failed to create member Pod", "pod", podKey.Name)
			return ctrl.Result{}, err
		}
		// The pod now carries the retained-from UID; only now may the claim
		// forget it.
		if err := r.clearRetainedPVCAnnotations(ctx, &member); err != nil {
			log.Error(err, "Failed to clear retained PVC annotations")
			return ctrl.Result{}, err
		}
		r.record(&member, "Normal", "PodCreated", fmt.Sprintf("Created member pod %s", podKey.Name))
		log.Info("Created member Pod", "pod", podKey.Name, "image", member.Spec.Image,
			"clientNodePort", clientNodePort, "peerNodePort", peerNodePort)
		// Nothing is proven yet: the identity is earned from a LIVE pod below.
		return r.updateStatus(ctx, &member, desired, clientNodePort, peerNodePort, "", "")
	}

	// A pass that crashed between the pod create and the clear above left
	// the retention annotations behind; the pod exists, so drop them now.
	if err := r.clearRetainedPVCAnnotations(ctx, &member); err != nil {
		log.Error(err, "Failed to clear retained PVC annotations")
		return ctrl.Result{}, err
	}

	// Rendered-spec drift (image, ports, TLS refs, probes) is reported, not
	// restarted: the pod keeps serving until the control operator's
	// coordinated drift roll deletes it — one member at a time, leader
	// last — and the recreation below lands the new template (#48,
	// ADR-0042). Init-container churn never reaches here: the hash
	// excludes it (podTemplateHash).
	desired := memberPod(&member, member.Status.PodName != "", clientNodePort, retainedFromUID)
	staleReason := ""
	if pod.Annotations[podHashAnnotation] != podTemplateHash(desired) {
		staleReason = podTemplateDriftReason(&pod, desired)
		if c := meta.FindStatusCondition(member.Status.Conditions, conditionPodTemplateStale); c == nil || c.Reason != staleReason {
			r.record(&member, "Warning", "PodTemplateStale", fmt.Sprintf(
				"Rendered pod template differs from the running pod (%s); waiting for the control operator's coordinated restart",
				staleReason))
		}
		log.Info("Member pod template is stale", "pod", podKey.Name, "area", staleReason,
			"image", member.Spec.Image)
	}

	// The observed applied-configuration identity (#15): EARNED from the
	// live pod, never assumed from spec. Two proofs are required, so an
	// operator upgrade and an in-place tamper fail independently: the
	// pod's template-hash annotation matches the currently rendered
	// template — a pod created by an older render generation carries a
	// different hash — and the live etcd container and volumes themselves
	// match the render by their process-shaping fields, so a pod whose
	// spec was changed without its annotation still cannot fake the
	// proof. The pod must also be running and ready: the readiness probe
	// dialed the member, so etcd is serving with exactly these args,
	// resources and priority. Anything else — a legacy member without a
	// configuration, a pending, drifted or tampered pod — reports nothing,
	// and the control operator's roll gate fails closed.
	appliedConfigHash := ""
	if cfg := member.Spec.EffectiveConfig; cfg != nil && staleReason == "" &&
		renderedPodMatchesRender(&pod, desired) &&
		pod.Status.Phase == corev1.PodRunning && podReady(&pod) {
		appliedConfigHash = effectiveconfig.Resolve(cfg).Identity()
	}

	return r.updateStatus(ctx, &member, &pod, clientNodePort, peerNodePort, staleReason, appliedConfigHash)
}

// validateRenderableSpec is Reconcile's fail-closed guard on the spec
// fields the renderer shapes the pod from (#15), checked in this order:
//
//   - An effective configuration the renderer cannot launch. The CRD schema
//     and the admission webhook reject it first, but a Member that slipped
//     past them — a webhook outage, an older CRD — must never have a pod
//     shaped by a config the renderer does not support.
//   - Verified architectures the renderer cannot project, on the same
//     terms: a Member that slipped past the schema and the webhook must
//     never have a pod shaped by a restriction the renderer does not
//     support.
//
// The first violation is recorded as a Warning event and returned; nil
// means the spec is renderable.
func (r *MemberReconciler) validateRenderableSpec(member *memberv1alpha1.Member) error {
	if cfg := member.Spec.EffectiveConfig; cfg != nil {
		if errs := effectiveconfig.Validate(cfg); len(errs) > 0 {
			err := fmt.Errorf("invalid spec.effectiveConfig: %s", errs.ToAggregate())
			r.record(member, "Warning", "EffectiveConfigInvalid", err.Error())
			return err
		}
	}
	if errs := memberv1alpha1.ValidateVerifiedArchitectures(member.Spec.VerifiedArchitectures); len(errs) > 0 {
		err := fmt.Errorf("invalid spec.verifiedArchitectures: %s", errs.ToAggregate())
		r.record(member, "Warning", "VerifiedArchitecturesInvalid", err.Error())
		return err
	}
	return nil
}

// reasonPodOwnershipUnknown is the PodRunning reason (and the Warning
// event) of a Member whose pod name is held by a pod it does not control
// (#15).
const reasonPodOwnershipUnknown = "PodOwnershipUnknown"

// memberKind is the kind a member pod's controller reference names.
const memberKind = "Member"

// podControlledBy reports whether the pod's CONTROLLER ownerReference names
// exactly this Member (#15): the Member API group, the Member kind, its
// name and its UID, with controller=true — the reference
// SetControllerReference stamps on every pod this reconciler creates (the
// only pod-creating path, Reconcile's step 4). A pod without a controller,
// or controlled by anything else — another incarnation of the same name,
// another controller — is not this member's pod. The version half of the
// API version is not compared: a served-version change of the Member API
// does not change who owns the pod.
func podControlledBy(pod *corev1.Pod, m *memberv1alpha1.Member) bool {
	ref := metav1.GetControllerOf(pod)
	if ref == nil || m.UID == "" {
		return false
	}
	gv, err := schema.ParseGroupVersion(ref.APIVersion)
	if err != nil {
		return false
	}
	return gv.Group == memberv1alpha1.GroupVersion.Group && ref.Kind == memberKind &&
		ref.Name == m.Name && ref.UID == m.UID
}

// describeController names a pod's controller for the ownership report.
func describeController(pod *corev1.Pod) string {
	ref := metav1.GetControllerOf(pod)
	if ref == nil {
		return "no controller"
	}
	return fmt.Sprintf("controller %s %s/%s (UID %s)", ref.APIVersion, ref.Kind, ref.Name, ref.UID)
}

// reportUnownedPod is the fail-safe answer to a same-name pod this Member
// does not control (#15): nothing is created, adopted, deleted or
// credited. The status keeps the ports and the last observed node — as
// while a pod is absent — but carries none of the pod's observations (no
// image, pod UID, pod IP, etcd version or applied configuration), and
// PodRunning reads False/PodOwnershipUnknown naming the pod's actual
// controller. The Warning event fires on the transition into the state.
// The pass requeues: a pod this Member does not own never triggers its
// reconcile on its own.
func (r *MemberReconciler) reportUnownedPod(ctx context.Context, member *memberv1alpha1.Member,
	pod *corev1.Pod, clientNodePort, peerNodePort int32) (ctrl.Result, error) {

	msg := fmt.Sprintf(
		"Pod %s/%s is not controlled by this Member (UID %s): it carries %s; it is not credited, adopted, replaced or deleted, and no pod is created until the name is free",
		pod.Namespace, pod.Name, member.UID, describeController(pod))
	if c := meta.FindStatusCondition(member.Status.Conditions, conditionPodRunning); c == nil ||
		c.Reason != reasonPodOwnershipUnknown {
		r.record(member, "Warning", reasonPodOwnershipUnknown, msg)
	}
	logf.FromContext(ctx).Info("Member pod name is held by a pod this Member does not control",
		"pod", pod.Name, "owner", describeController(pod))
	status := memberv1alpha1.MemberStatus{
		ObservedGeneration: member.Generation,
		ClientNodePort:     clientNodePort,
		PeerNodePort:       peerNodePort,
		NodeName:           member.Status.NodeName,
		NodeIP:             member.Status.NodeIP,
	}
	meta.SetStatusCondition(&status.Conditions, metav1.Condition{
		Type:               conditionPodRunning,
		Status:             metav1.ConditionFalse,
		Reason:             reasonPodOwnershipUnknown,
		Message:            msg,
		ObservedGeneration: member.Generation,
	})
	if !statusEqual(member.Status, status) {
		member.Status = status
		if err := r.persistStatus(ctx, member); err != nil {
			logf.FromContext(ctx).Error(err, "Failed to update Member status")
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{RequeueAfter: cleanupPoll}, nil
}

// reconcilePaused records the paused state on a Member carrying the pause
// annotation (AnnotationPaused, #21, ADR-0052): the Paused condition is
// set True while every other status field — the PodRunning observation,
// the node and port facts — is preserved exactly as it stood, so the
// control operator and the runbook keep the pre-pause picture. A Normal
// ReconcilePaused event is emitted and the status is written only on the
// transition into the paused state; a steady paused state writes nothing.
// Reconciliation returns without touching the pod, Service, PVCs or
// bootstrap ConfigMap: the pause is what makes the runbook's
// --force-new-cluster step safe from this operator's interference.
func (r *MemberReconciler) reconcilePaused(ctx context.Context, m *memberv1alpha1.Member) (ctrl.Result, error) {
	status := *m.Status.DeepCopy()
	meta.SetStatusCondition(&status.Conditions, metav1.Condition{
		Type:               memberv1alpha1.ConditionPaused,
		Status:             metav1.ConditionTrue,
		Reason:             "Paused",
		Message:            "Reconciliation paused via annotation for operator recovery",
		ObservedGeneration: m.Generation,
	})
	if statusEqual(m.Status, status) {
		return ctrl.Result{}, nil
	}
	m.Status = status
	if err := r.persistStatus(ctx, m); err != nil {
		logf.FromContext(ctx).Error(err, "Failed to update Member status")
		return ctrl.Result{}, err
	}
	r.record(m, "Normal", "ReconcilePaused", "Reconciliation paused via annotation for operator recovery")
	return ctrl.Result{}, nil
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
func memberPodPorts(m *memberv1alpha1.Member) (clientPort, peerPort int32) {
	clientPort, peerPort = m.Spec.ClientPort, m.Spec.PeerPort
	if clientPort == 0 {
		clientPort = defaultClientPort
	}
	if peerPort == 0 {
		peerPort = defaultPeerPort
	}
	return clientPort, peerPort
}

// memberService renders the per-member NodePort Service. Both ports leave
// nodePort unset, so the plane's API server assigns from its
// --service-node-port-range.
//
// The traffic policy is Local for every member (ADR-0036, superseding the
// Cluster policy of ADR-0032 D6). The advertised address is the IP of the
// node the pod runs on, so the pod's own node is always the one peers and
// clients dial and Local costs no reachability. It preserves the connection's
// source address, which is what etcd's peer listener matches the client
// certificate's SANs against: an inbound peer connection carries the dialing
// member's node IP (its outbound traffic leaves through the node's SNAT), and
// that IP is the SAN of its certificate. No SAN-verification skip is needed
// and none is rendered.
//
// publishNotReadyAddresses is required for bootstrap: the member cannot
// become Ready (or reach its peers) until that NodePort answers, and a Local
// Service publishes no endpoints for a pod that is not Ready (ADR-0030).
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
			ExternalTrafficPolicy:    corev1.ServiceExternalTrafficPolicyLocal,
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
// so this never rewrites it — create-or-verify, never mutate. The one
// exception is a claim retained for this member by its predecessor (#42):
// it is adopted — controller reference taken — so the successor runs on the
// retained data, and the predecessor's UID it records (annRetainedFromUID)
// is returned for the pod (#56). The retention annotations are NOT cleared
// here: they stay until the member's pod exists (clearRetainedPVCAnnotations),
// so a pod create that fails never loses the retained-from UID. The
// retention sweep leaves the claim alone meanwhile, since its Member exists.
// A hostPath member has no templates and this is a no-op.
func (r *MemberReconciler) ensurePVCs(ctx context.Context, m *memberv1alpha1.Member) (retainedFromUID string, err error) {
	for i := range m.Spec.VolumeClaimTemplates {
		tmpl := &m.Spec.VolumeClaimTemplates[i]
		if tmpl.Spec == nil {
			return "", fmt.Errorf("volume claim template %q has no spec", tmpl.Name)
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
			return "", err
		}
		var existing corev1.PersistentVolumeClaim
		err := r.Get(ctx, client.ObjectKeyFromObject(desired), &existing)
		if apierrors.IsNotFound(err) {
			if err := r.Create(ctx, desired); err != nil && !apierrors.IsAlreadyExists(err) {
				return "", err
			}
			continue
		}
		if err != nil {
			return "", err
		}
		// A claim its predecessor retained for this member's identity: take
		// it back. The retention path cleared the owner references, so the
		// claim survived the predecessor's deletion; adoption restores the
		// controller reference. Only the owner references change — the spec
		// and the data it holds are untouched.
		if existing.Annotations[annRetainedFor] != m.Namespace+"/"+m.Name {
			continue
		}
		if uid := existing.Annotations[annRetainedFromUID]; uid != "" && retainedFromUID == "" {
			retainedFromUID = uid
		}
		if metav1.IsControlledBy(&existing, m) {
			continue
		}
		base := existing.DeepCopy()
		if err := controllerutil.SetControllerReference(m, &existing, r.Scheme); err != nil {
			return "", err
		}
		if err := r.Patch(ctx, &existing, client.MergeFrom(base)); err != nil {
			return "", err
		}
	}
	return retainedFromUID, nil
}

// clearRetainedPVCAnnotations drops the retention annotations from the
// member's adopted claims once its pod exists (#56): the pod carries the
// retained-from UID from then on, and the retention sweep must never see an
// adopted claim as unadopted once its Member is gone. A claim retained for
// another identity is not ours to touch. Idempotent: a claim without the
// annotations is left alone.
func (r *MemberReconciler) clearRetainedPVCAnnotations(ctx context.Context, m *memberv1alpha1.Member) error {
	for i := range m.Spec.VolumeClaimTemplates {
		var claim corev1.PersistentVolumeClaim
		key := types.NamespacedName{Namespace: m.Namespace, Name: pvcName(m, m.Spec.VolumeClaimTemplates[i].Name)}
		if err := r.Get(ctx, key, &claim); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return err
		}
		retainedFor, hasFor := claim.Annotations[annRetainedFor]
		_, hasAt := claim.Annotations[annRetainedAt]
		_, hasUID := claim.Annotations[annRetainedFromUID]
		if !hasFor && !hasAt && !hasUID {
			continue
		}
		if retainedFor != "" && retainedFor != m.Namespace+"/"+m.Name {
			continue
		}
		base := claim.DeepCopy()
		delete(claim.Annotations, annRetainedFor)
		delete(claim.Annotations, annRetainedAt)
		delete(claim.Annotations, annRetainedFromUID)
		if err := r.Patch(ctx, &claim, client.MergeFrom(base)); client.IgnoreNotFound(err) != nil {
			return err
		}
	}
	return nil
}

// serviceNodePorts reads the assigned client and peer NodePorts.
func serviceNodePorts(svc *corev1.Service) (clientPort, peerPort int32) {
	for _, p := range svc.Spec.Ports {
		switch p.Name {
		case "client":
			clientPort = p.NodePort
		case "peer":
			peerPort = p.NodePort
		}
	}
	return clientPort, peerPort
}

// driftSpec is the pod spec as drift detection sees it: the rendered spec
// with the areas that must not restart a member removed.
//
// The init containers are excluded (#48, ADR-0042): they are orchestration
// — the etcd-version stamp (#44), the data wipe (#16, #4) — and never shape
// the running etcd process, so changing them must restart nothing. The
// hash landing the stamp on a standing fleet is a non-event, and the same
// holds for any future init-level change.
//
// The scheduling constraints derived from the adopted node (the hostPath
// hostname pin and the PVC preferred node affinity) are left out: they only
// take effect on a pod created after adoption, and the pod that existed
// before adoption is already on the node being adopted. Hashing them would
// report drift on every member at its first adoption and at every
// re-advertise, for nothing — the node cannot change under a running pod.
// The required term of node affinity is the one exception: it never comes
// from adoption, only from spec.verifiedArchitectures (#15), which is
// immutable for the member's life — so a pod that lacks it (one created by
// an older operator before the field was rendered) reports drift and is
// rolled by control rather than running on unrestricted. A legacy member
// has no required term, and its node affinity nils out here exactly as
// before, so its hash — and the pinned legacy digests — do not move.
func driftSpec(pod *corev1.Pod) *corev1.PodSpec {
	spec := pod.Spec.DeepCopy()
	spec.InitContainers = nil
	delete(spec.NodeSelector, hostnameLabel)
	if len(spec.NodeSelector) == 0 {
		spec.NodeSelector = nil
	}
	if spec.Affinity != nil {
		if na := spec.Affinity.NodeAffinity; na != nil {
			na.PreferredDuringSchedulingIgnoredDuringExecution = nil
			if na.RequiredDuringSchedulingIgnoredDuringExecution == nil {
				spec.Affinity.NodeAffinity = nil
			}
		}
	}
	return spec
}

// podTemplateHash fingerprints driftSpec of the rendered pod: two pods
// whose process-shaping specs are equal hash equal, and any drift between
// the rendered and the live spec shows as a hash mismatch.
func podTemplateHash(pod *corev1.Pod) string {
	b, err := json.Marshal(driftSpec(pod))
	if err != nil {
		// Marshal of a well-formed PodSpec cannot fail; fall back to a
		// constant so drift is still detected (hash never matches).
		return "unhashable"
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:8])
}

// podTemplateDriftReason names the area of the rendered pod spec that
// differs from the live pod. It is the reason of the PodTemplateStale
// condition, so the control operator's drift roll and the on-call read
// what changed without diffing the specs themselves. Called only on a
// hash mismatch, so at least one area differs.
//
// The comparison covers only the fields memberPod renders. The API
// server defaults the rest on a created pod (termination message, image
// pull policy, probe thresholds, configMap defaultMode), so comparing
// the full live objects would report drift that is only defaulting.
func podTemplateDriftReason(live, desired *corev1.Pod) string {
	if !renderedContainersEqual(live.Spec.Containers, desired.Spec.Containers) {
		return "EtcdContainerChanged"
	}
	if !renderedVolumesEqual(live.Spec.Volumes, desired.Spec.Volumes) {
		return "VolumesChanged"
	}
	return "PodSpecChanged"
}

// renderedContainer keeps the etcd container fields memberPod renders;
// everything else on a live container is API-server defaulting. The env
// var sources keep only the fields the renderer sets — the API server
// defaults a fieldRef's apiVersion to v1, and a defaulted live pod must
// compare equal to the render (#15).
func renderedContainer(c corev1.Container) corev1.Container {
	out := corev1.Container{
		Name:         c.Name,
		Image:        c.Image,
		Command:      c.Command,
		Args:         c.Args,
		Env:          c.Env,
		VolumeMounts: c.VolumeMounts,
		Resources:    c.Resources,
	}
	for i := range out.Env {
		if src := out.Env[i].ValueFrom; src != nil && src.FieldRef != nil {
			out.Env[i].ValueFrom = &corev1.EnvVarSource{
				FieldRef: &corev1.ObjectFieldSelector{FieldPath: src.FieldRef.FieldPath},
			}
		}
	}
	if c.ReadinessProbe != nil {
		// The thresholds are defaulted; the handler and the timings the
		// renderer sets are not.
		out.ReadinessProbe = &corev1.Probe{
			ProbeHandler:   c.ReadinessProbe.ProbeHandler,
			PeriodSeconds:  c.ReadinessProbe.PeriodSeconds,
			TimeoutSeconds: c.ReadinessProbe.TimeoutSeconds,
		}
	}
	return out
}

// renderedContainersEqual compares the member pod's containers by their
// rendered fields.
func renderedContainersEqual(a, b []corev1.Container) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !equality.Semantic.DeepEqual(renderedContainer(a[i]), renderedContainer(b[i])) {
			return false
		}
	}
	return true
}

// renderedVolume keeps the volume identity memberPod renders; the
// sources' remaining fields are API-server defaulting.
func renderedVolume(v corev1.Volume) corev1.Volume {
	out := corev1.Volume{Name: v.Name}
	switch {
	case v.Secret != nil:
		out.Secret = &corev1.SecretVolumeSource{SecretName: v.Secret.SecretName, Items: v.Secret.Items}
	case v.ConfigMap != nil:
		out.ConfigMap = &corev1.ConfigMapVolumeSource{
			LocalObjectReference: v.ConfigMap.LocalObjectReference, Items: v.ConfigMap.Items}
	case v.PersistentVolumeClaim != nil:
		out.PersistentVolumeClaim = &corev1.PersistentVolumeClaimVolumeSource{
			ClaimName: v.PersistentVolumeClaim.ClaimName, ReadOnly: v.PersistentVolumeClaim.ReadOnly}
	case v.HostPath != nil:
		out.HostPath = &corev1.HostPathVolumeSource{Path: v.HostPath.Path, Type: v.HostPath.Type}
	}
	return out
}

// renderedVolumesEqual compares the member pod's volumes by their
// rendered identity.
func renderedVolumesEqual(a, b []corev1.Volume) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !equality.Semantic.DeepEqual(renderedVolume(a[i]), renderedVolume(b[i])) {
			return false
		}
	}
	return true
}

// renderedCanonical renders a value to its canonical JSON encoding: the
// comparison basis of the applied-configuration proof (#15). A
// resource.Quantity that survived an API-server round-trip does not
// DeepEqual a freshly constructed one — the same value keeps different
// internal representations — while its canonical JSON is the value
// itself ("300m"), so the encoding holds exactly when the values do
// (TestRenderedComparisonSurvivesQuantityRoundTrip pins this). Marshal
// of these types cannot fail; the constant keeps a hypothetical failure
// from ever comparing equal.
func renderedCanonical(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return "unrenderable"
	}
	return string(b)
}

// renderedPodMatchesRender reports whether the live pod carries the
// process-shaping fields of the freshly rendered template: the pod's
// priority and automount opt-out, and by their rendered fields compared
// in canonical JSON, the etcd container (image, command, args, env,
// mounts, resources, probe) and the volumes it mounts. It is the
// structural half of the applied-configuration proof — the pod's stored
// template-hash annotation says which render generation created it, and
// this says what it runs now, so an in-place spec change cannot ride a
// matching annotation.
//
// The live pod of a member that did not opt out of the service-account
// token carries what a real API server's admission added on create: the
// ServiceAccount plugin's projected credential volume and its mount in
// every container (#15 RM). The render never carries them, so exactly
// that projection — and nothing else — is excused here (see
// admittedAPIAccessNames). Every operator-owned volume and mount must
// then match the render one for one, in order, by its rendered identity,
// so a shadow or overlapping data, TLS, bootstrap or restore mount, or a
// volume wearing the injected name but not the plugin's shape, still
// fails the proof.
func renderedPodMatchesRender(live, desired *corev1.Pod) bool {
	if live.Spec.PriorityClassName != desired.Spec.PriorityClassName {
		return false
	}
	if !equality.Semantic.DeepEqual(live.Spec.AutomountServiceAccountToken,
		desired.Spec.AutomountServiceAccountToken) {
		return false
	}
	injected := admittedAPIAccessNames(live)
	liveContainers := make([]corev1.Container, 0, len(live.Spec.Containers))
	for i := range live.Spec.Containers {
		// A copy: the live object belongs to the client's cache and must
		// not be mutated, and the mounts are filtered below.
		c := *live.Spec.Containers[i].DeepCopy()
		mounts := make([]corev1.VolumeMount, 0, len(c.VolumeMounts))
		for _, mnt := range c.VolumeMounts {
			if injected[mnt.Name] && mnt.MountPath == serviceAccountMountPath && mnt.ReadOnly {
				continue
			}
			mounts = append(mounts, mnt)
		}
		c.VolumeMounts = mounts
		liveContainers = append(liveContainers, c)
	}
	liveVolumes := make([]corev1.Volume, 0, len(live.Spec.Volumes))
	for i := range live.Spec.Volumes {
		if injected[live.Spec.Volumes[i].Name] {
			continue
		}
		liveVolumes = append(liveVolumes, live.Spec.Volumes[i])
	}
	if len(liveContainers) != len(desired.Spec.Containers) ||
		len(liveVolumes) != len(desired.Spec.Volumes) {
		return false
	}
	for i := range liveContainers {
		if renderedCanonical(renderedContainer(liveContainers[i])) !=
			renderedCanonical(renderedContainer(desired.Spec.Containers[i])) {
			return false
		}
	}
	for i := range liveVolumes {
		if renderedCanonical(renderedVolume(liveVolumes[i])) !=
			renderedCanonical(renderedVolume(desired.Spec.Volumes[i])) {
			return false
		}
	}
	return true
}

// kubeAPIAccessPrefix is the name prefix of the projected volume the
// ServiceAccount admission plugin injects into every pod that did not opt
// out of the service-account token, and serviceAccountMountPath is the
// path it mounts the projection at in every container. Both are
// kube-apiserver facts, not operator choices (#15 RM): the plugin picks
// a random suffix after the prefix and always mounts read-only.
const (
	kubeAPIAccessPrefix     = "kube-api-access-"
	serviceAccountMountPath = "/var/run/secrets/kubernetes.io/serviceaccount"
)

// isAdmittedAPIAccessVolume reports whether v is the ServiceAccount
// admission plugin's injected credential projection: a projected volume
// under the reserved kube-api-access- name whose sources are only the
// plugin's own — a service-account token, the plane's root-CA ConfigMap
// and the namespace downward API — with the token actually present. A
// projection without a token source, or carrying anything else (a
// projected Secret, an unknown source), is not the plugin's work
// whatever its name, and is not excused from the render comparison.
func isAdmittedAPIAccessVolume(v corev1.Volume) bool {
	if !strings.HasPrefix(v.Name, kubeAPIAccessPrefix) || v.Projected == nil {
		return false
	}
	sawToken := false
	for _, src := range v.Projected.Sources {
		switch {
		case src.ServiceAccountToken != nil:
			sawToken = true
		case src.ConfigMap != nil:
			// The plane's root CA bundle; its name and items vary by cluster.
		case src.DownwardAPI != nil:
			// The pod's namespace.
		default:
			return false
		}
	}
	return sawToken
}

// admittedAPIAccessNames returns the names of the live pod's volumes that
// the ServiceAccount admission plugin injected AND that are mounted,
// read-only, at the well-known service-account path in a main container.
// The plugin always mounts its projection exactly so; a volume wearing
// the injected shape but mounted elsewhere — shadowing the data, TLS,
// bootstrap or restore mounts — or not mounted at all is not admitted
// defaulting, keeps its place in the comparison, and fails the proof.
func admittedAPIAccessNames(pod *corev1.Pod) map[string]bool {
	names := map[string]bool{}
	for i := range pod.Spec.Volumes {
		v := &pod.Spec.Volumes[i]
		if !isAdmittedAPIAccessVolume(*v) {
			continue
		}
		for j := range pod.Spec.Containers {
			for _, mnt := range pod.Spec.Containers[j].VolumeMounts {
				if mnt.Name == v.Name && mnt.MountPath == serviceAccountMountPath && mnt.ReadOnly {
					names[v.Name] = true
				}
			}
		}
	}
	return names
}

// record emits an event unless no recorder is configured (unit tests).
func (r *MemberReconciler) record(m *memberv1alpha1.Member, t, reason, msg string) {
	if r.Recorder != nil {
		r.Recorder.Event(m, t, reason, msg)
	}
}

func podImage(pod *corev1.Pod) string {
	for i := range pod.Spec.Containers {
		if pod.Spec.Containers[i].Name == etcdContainer {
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

// podEtcdVersion reads the pod-start stamp: the etcd-version init
// container's termination message, parsed (#44). The second return is
// true when the init container exited 0 but its output did not parse —
// the version is unknown, not absent, and the caller reports it.
func podEtcdVersion(pod *corev1.Pod) (version string, unreadable bool) {
	for i := range pod.Status.InitContainerStatuses {
		s := &pod.Status.InitContainerStatuses[i]
		if s.Name != etcdVersionContainer {
			continue
		}
		if s.State.Terminated == nil || s.State.Terminated.ExitCode != 0 {
			// Not finished, or failed outright: the version is not
			// measured yet (a failed init container keeps the pod from
			// starting at all — the fail-closed shape).
			return "", false
		}
		version, ok := etcdbinary.ParseVersionOutput(s.State.Terminated.Message)
		if !ok {
			return "", true
		}
		return version, false
	}
	return "", false
}

// updateStatus stamps the observed state onto the Member: the pod's
// address fields, the etcd version its init container measured, the
// observed applied-configuration identity (#15), and the PodRunning and
// PodTemplateStale conditions. staleReason is empty when the live pod
// matches the rendered template; otherwise it names the drifted area and
// the PodTemplateStale condition is set. appliedConfigHash is the
// identity Reconcile EARNED from the live pod (empty whenever nothing is
// proven — see the Reconcile gate); updateStatus only publishes it.
func (r *MemberReconciler) updateStatus(ctx context.Context, member *memberv1alpha1.Member,
	pod *corev1.Pod, clientNodePort, peerNodePort int32, staleReason, appliedConfigHash string) (ctrl.Result, error) {

	conditionStatus, reason, message := metav1.ConditionTrue, conditionPodRunning, "Member pod is running and ready"
	switch {
	case pod == nil:
		conditionStatus, reason, message = metav1.ConditionFalse, "PodStarting",
			"Member pod is being created"
	case pod.Status.Phase == "":
		conditionStatus, reason, message = metav1.ConditionFalse, "PodStarting",
			"Member pod has been created"
	case pod.Status.Phase == corev1.PodPending:
		conditionStatus, reason, message = metav1.ConditionFalse, "PodPending", "Member pod is pending"
	case pod.Status.Phase == corev1.PodFailed:
		conditionStatus, reason, message = metav1.ConditionFalse, "PodFailed", "Member pod failed"
	case pod.Status.Phase == corev1.PodRunning && !podReady(pod):
		conditionStatus, reason, message = metav1.ConditionFalse, "PodNotReady", "Member pod is running but not ready"
		// A running pod that is not ready for want of the control operator,
		// not of etcd: say so, so waiting is distinguishable from broken.
		switch {
		case !bootstrapReady(member):
			reason, message = reasonAwaitingBootstrap,
				"Pod is waiting for the control operator to adopt its address and project the bootstrap configuration"
		case pod.Status.HostIP != "" && member.Spec.Advertisement.Address != pod.Status.HostIP:
			reason, message = reasonAwaitingReadvertise, fmt.Sprintf(
				"Pod runs on node IP %s but the member advertises %s; waiting for the control operator to re-adopt",
				pod.Status.HostIP, member.Spec.Advertisement.Address)
		}
	}

	status := memberv1alpha1.MemberStatus{
		ObservedGeneration: member.Generation,
		ClientNodePort:     clientNodePort,
		PeerNodePort:       peerNodePort,
		// The last observed node is kept while the pod is gone or not yet
		// scheduled, so a recreation reads as pending, not as a new member.
		NodeName: member.Status.NodeName,
		NodeIP:   member.Status.NodeIP,
	}
	if pod != nil {
		status.PodName = pod.Name
		status.Image = podImage(pod)
		if pod.Spec.NodeName != "" && pod.Status.HostIP != "" {
			status.NodeName = pod.Spec.NodeName
			status.NodeIP = pod.Status.HostIP
		}
		// The pod IP is NOT kept while the pod is gone: it names exactly
		// one pod, and the serving certificate that carries it (#42,
		// ND12) must not keep certifying the address of a pod that no
		// longer exists.
		status.PodIP = pod.Status.PodIP
		// The pod UID is NOT kept either (same lifecycle as the pod IP):
		// it ties the observations below to one pod, and a recreated pod
		// reports empty until it is observed (#15).
		status.PodUID = string(pod.UID)
		// The etcd version is NOT kept either (same lifecycle as the pod
		// IP): the stamp certifies one pod's binary, and a pod that has
		// not finished its etcd-version init container has not been
		// measured yet (#44).
		version, unreadable := podEtcdVersion(pod)
		status.EtcdVersion = version
		if unreadable {
			// The init container exited 0 but its output does not parse.
			// The stamp stays empty — unknown, never guessed — and the
			// event says why. Emitted on every pass that sees the output;
			// the recorder aggregates repeats.
			r.record(member, "Warning", "EtcdVersionUnreadable",
				"The etcd-version init container terminated successfully but its output did not parse")
		}
	}
	// The observed applied-configuration identity (#15): published here,
	// earned in Reconcile from the live pod. It is empty whenever nothing
	// is proven: a legacy member without a configuration, a pod rendered
	// by an older template or an older operator, a drifted, tampered,
	// pending or deleted pod. The value is the canonical identity both
	// operators derive through pkg/effectiveconfig, so the control
	// operator's roll gate compares it against its own resolution of the
	// target instead of trusting spec.
	status.AppliedConfigHash = appliedConfigHash
	meta.SetStatusCondition(&status.Conditions, metav1.Condition{
		Type:               conditionPodRunning,
		Status:             conditionStatus,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: member.Generation,
	})
	if staleReason != "" {
		meta.SetStatusCondition(&status.Conditions, metav1.Condition{
			Type:               conditionPodTemplateStale,
			Status:             metav1.ConditionTrue,
			Reason:             staleReason,
			Message:            "The rendered pod template differs from the running pod; the pod keeps serving until the control operator's coordinated drift roll restarts it",
			ObservedGeneration: member.Generation,
		})
	}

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
		a.ClientNodePort != b.ClientNodePort || a.PeerNodePort != b.PeerNodePort ||
		a.NodeName != b.NodeName || a.NodeIP != b.NodeIP || a.PodIP != b.PodIP ||
		a.PodUID != b.PodUID || a.EtcdVersion != b.EtcdVersion ||
		a.AppliedConfigHash != b.AppliedConfigHash {
		return false
	}
	// ConditionPaused is compared so the transition into and out of the
	// paused state (#21) always persists: updateStatus builds its status
	// without the Paused condition, so without this entry the removal
	// would read as no change and a once-paused Member would keep
	// reporting Paused forever.
	for _, t := range []string{conditionPodRunning, conditionPodTemplateStale, memberv1alpha1.ConditionPaused} {
		ca := meta.FindStatusCondition(a.Conditions, t)
		cb := meta.FindStatusCondition(b.Conditions, t)
		if (ca == nil) != (cb == nil) {
			return false
		}
		if ca != nil && (ca.Status != cb.Status || ca.Reason != cb.Reason) {
			return false
		}
	}
	return true
}

// bootstrapReady reports whether the member has what etcd needs to start: an
// adopted address and the bootstrap member list. Until then the pod waits.
func bootstrapReady(m *memberv1alpha1.Member) bool {
	return m.Spec.Advertisement.Address != "" && len(m.Spec.InitialCluster) > 0
}

// bootstrapFlags are the etcd flags that carry the adopted address or the
// bootstrap list, one per line. They are not container args: the pod exists
// before they are known and they change on every re-advertise, so they travel
// in the bootstrap ConfigMap and the gate appends them when it starts etcd.
func bootstrapFlags(m *memberv1alpha1.Member, clientNodePort, peerNodePort int32) []string {
	clusterState := m.Spec.InitialClusterState
	if clusterState == "" {
		clusterState = "new" // pre-existing CRs predate the field (ADR-0019)
	}
	addr := m.Spec.Advertisement.Address
	return []string{
		fmt.Sprintf("--advertise-client-urls=https://%s:%d", addr, clientNodePort),
		fmt.Sprintf("--initial-advertise-peer-urls=https://%s:%d", addr, peerNodePort),
		fmt.Sprintf("--initial-cluster=%s", strings.Join(bootstrapPeers(m), ",")),
		fmt.Sprintf("--initial-cluster-state=%s", clusterState),
	}
}

// bootstrapPeers renders the static initial cluster as etcd flag values:
// name=peerURL per entry. Shared by the bootstrap flags and, comma-joined,
// by the bootstrap ConfigMap's initial-cluster key, whose scalar the
// snapshot restore (#6) passes to etcdutl --initial-cluster.
func bootstrapPeers(m *memberv1alpha1.Member) []string {
	peers := make([]string, 0, len(m.Spec.InitialCluster))
	for _, p := range m.Spec.InitialCluster {
		peers = append(peers, fmt.Sprintf("%s=%s", p.Name, p.PeerURL))
	}
	return peers
}

// bootstrapConfigMapName is the member's bootstrap ConfigMap.
func bootstrapConfigMapName(m *memberv1alpha1.Member) string {
	return m.Spec.MemberName + "-bootstrap"
}

// bootstrapConfigMap renders the files the pod's gate reads: address is
// the adopted advertised address, flags the address-bearing etcd flags.
// Both are empty while the member has not been adopted, which keeps etcd
// stopped. Once adopted, the restore metadata follows (#6): member-name,
// peer-url, initial-cluster and initial-cluster-token as clean scalars, so
// the gate's snapshot restore passes them to etcdutl without parsing the
// flag lines apart; they are absent — like address and flags are empty —
// until adoption, and a member that restores nothing never reads them.
func bootstrapConfigMap(m *memberv1alpha1.Member, clientNodePort, peerNodePort int32) *corev1.ConfigMap {
	data := map[string]string{"address": "", "flags": ""}
	if bootstrapReady(m) {
		addr := m.Spec.Advertisement.Address
		data["address"] = addr
		data["flags"] = strings.Join(bootstrapFlags(m, clientNodePort, peerNodePort), "\n") + "\n"
		data["member-name"] = m.Spec.MemberName
		data["peer-url"] = fmt.Sprintf("https://%s:%d", addr, peerNodePort)
		data["initial-cluster"] = strings.Join(bootstrapPeers(m), ",")
		data["initial-cluster-token"] = m.Spec.InitialClusterToken
	}
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      bootstrapConfigMapName(m),
			Namespace: m.Namespace,
			Labels:    memberLabels(m),
		},
		Data: data,
	}
}

// ensureBootstrapConfigMap creates or updates the bootstrap ConfigMap to the
// member's current spec. Updating it is the whole of a re-advertise on this
// side: the kubelet projects the new content into the running pod and the
// gate, which holds etcd until the address matches the node, lets it start.
func (r *MemberReconciler) ensureBootstrapConfigMap(ctx context.Context, m *memberv1alpha1.Member,
	clientNodePort, peerNodePort int32) error {

	desired := bootstrapConfigMap(m, clientNodePort, peerNodePort)
	if err := controllerutil.SetControllerReference(m, desired, r.Scheme); err != nil {
		return err
	}
	var existing corev1.ConfigMap
	err := r.Get(ctx, client.ObjectKeyFromObject(desired), &existing)
	if apierrors.IsNotFound(err) {
		if err := r.Create(ctx, desired); err != nil && !apierrors.IsAlreadyExists(err) {
			return err
		}
		return nil
	}
	if err != nil {
		return err
	}
	if equality.Semantic.DeepEqual(existing.Data, desired.Data) {
		return nil
	}
	existing.Data = desired.Data
	return r.Update(ctx, &existing)
}

// gateScript is what the etcd container runs. It holds etcd back until the
// bootstrap ConfigMap carries an address equal to the pod's own node IP (the
// downward API's status.hostIP, read when the container starts) and then
// execs etcd with the static flags (its args) plus the address-bearing ones
// from the file. A mismatch is not an error: it means the control operator
// has not adopted — or re-adopted, after the pod moved or its node's IP
// changed — the address yet, so the loop waits and logs the state once.
// Running the same script on every container start covers first start, a
// restarted container and a recreated pod alike. The OpenShift etcd image
// ships sh, cat, curl and find (the data wipe already relies on sh and
// find); the script adds no tool beyond them and no image to the supply
// chain.
//
// Between the bootstrap wait and the exec, the script restores the snapshot
// of a member created with spec.restore (#6, ADR-0055): by then the data
// wipe has stamped the member UID marker and the bootstrap ConfigMap
// carries the adopted address and, as scalars, the restore metadata. The
// restore fires only while the member has no database of its own
// (member/snap/db absent), which makes it idempotent: once the snapshot is
// in, every later start — including one after the control operator deleted
// the short-lived Secret — skips straight to etcd. The member UID marker is
// never touched, the snapshot stages under .restore-staging on the member's
// own data volume (never the container's root filesystem), and an S3 XML
// error document — what a failed presigned download returns — fails closed
// instead of restoring garbage. The RESTORE_EXPECTED environment variable
// (set when spec.restore is configured) closes the startup race: the pod
// may start before the control operator has written the restore Secret, and
// a member that asked for a snapshot must never boot an empty database, so
// the gate waits for the URL file to appear instead of starting etcd.
//
// The URL the Secret carries is a SigV4 presigned request, so its query
// string holds X-Amz-Signature and X-Amz-Security-Token credentials. curl
// needs the full URL, but the gate's log lines never print it: every
// message names the object with the query string stripped
// (url_redacted="${url%%\?*}"), so a failed download or a successful
// restore cannot leak the presign material into pod logs.
const gateScript = `dir=` + bootstrapDir + `
last=""
while :; do
  want="$(cat "$dir/address" 2>/dev/null)"
  if [ -z "$want" ] || [ ! -s "$dir/flags" ]; then
    msg="waiting for the bootstrap configuration: the address has not been adopted yet"
  elif [ "$want" != "$NODE_IP" ]; then
    msg="advertised address $want is not this node's IP $NODE_IP: waiting for re-adoption"
  else
    break
  fi
  if [ "$msg" != "$last" ]; then echo "$msg"; last="$msg"; fi
  sleep 2
done
while IFS= read -r flag; do
  if [ -n "$flag" ]; then set -- "$@" "$flag"; fi
done < "$dir/flags"
data_dir=` + memberData + `
restore_url=` + restoreDir + `/` + memberv1alpha1.RestoreSecretURLKey + `
if [ ! -f "$data_dir/member/snap/db" ]; then
  url=""
  while :; do
    if [ -s "$restore_url" ]; then
      url="$(cat "$restore_url")"
      break
    fi
    if [ "$RESTORE_EXPECTED" != "true" ]; then
      break
    fi
    msg="waiting for restore snapshot secret URL"
    if [ "$msg" != "$last" ]; then echo "$msg"; last="$msg"; fi
    sleep 2
  done
  if [ -n "$url" ]; then
    url_redacted="${url%%\?*}"
    staging="$data_dir/.restore-staging"
    rm -rf "$staging"
    mkdir -p "$staging"
    if ! ` + etcdbinary.CurlBin + ` -fsSL --retry 3 --retry-delay 2 -o "$staging/snapshot.db" "$url"; then
      echo "snapshot download from $url_redacted failed" >&2
      rm -rf "$staging"
      exit 1
    fi
    if [ "$(head -c 5 "$staging/snapshot.db")" = "<?xml" ]; then
      echo "snapshot download from $url_redacted returned an XML error document, not an etcd snapshot" >&2
      rm -rf "$staging"
      exit 1
    fi
    restore_bin=` + etcdbinary.EtcdutlBin + `
    if [ ! -x "$restore_bin" ]; then
      restore_bin=` + etcdbinary.EtcdctlBin + `
      ETCDCTL_API=3
      export ETCDCTL_API
    fi
    if ! "$restore_bin" snapshot status "$staging/snapshot.db" -w table; then
      echo "snapshot status check of the downloaded file failed" >&2
      rm -rf "$staging"
      exit 1
    fi
    if ! "$restore_bin" snapshot restore "$staging/snapshot.db" \
      --data-dir="$staging/data" \
      --name="$(cat "$dir/member-name")" \
      --initial-advertise-peer-urls="$(cat "$dir/peer-url")" \
      --initial-cluster="$(cat "$dir/initial-cluster")" \
      --initial-cluster-token="$(cat "$dir/initial-cluster-token")" \
      --bump-revision=1000000000 \
      --mark-compacted; then
      echo "snapshot restore failed" >&2
      rm -rf "$staging"
      exit 1
    fi
    rm -rf "$data_dir/member"
    if ! mv "$staging/data/member" "$data_dir/member"; then
      echo "moving the restored member directory into $data_dir failed" >&2
      rm -rf "$staging"
      exit 1
    fi
    rm -rf "$staging"
    echo "restored snapshot from $url_redacted into $data_dir"
  fi
fi
echo "starting etcd on $want"
exec ` + etcdbinary.EtcdBin + ` "$@"`

// memberPod renders the desired member pod: bare (no workload controller),
// pod-network, mTLS on both listeners (ADR-0003), with the standard
// behind-NAT listen/advertise split — etcd listens on the pod ports and
// advertises the NodePorts its Service was assigned (ADR-0030).
//
// The pod does not carry the advertised address: it exists before the address
// does (ADR-0036). etcd starts through gateScript from the bootstrap
// ConfigMap, so the rendered spec — and podTemplateHash — is identical before
// and after adoption and across every re-advertise.
//
// Scheduling follows the backing and the adoption state. A zone, when
// assigned, is always a required node selector. After adoption a hostPath
// member is required-pinned to its node (its data lives there); a PVC-backed
// member only prefers it, to avoid gratuitous moves when its pod is
// recreated, and is free to reschedule: the claim, not the node, holds the
// data (ADR-0032). Before adoption neither is constrained by node. Every pod
// softly prefers not to share a node with another member pod, replacing the
// retired hard per-node cap (ADR-0030 D6).
//
// dataWiped tells the one-shot data wipe whether this member's data was
// already initialized (every pod after the first for this CR); it lands in
// an annotation read by the init container through the downward API, never
// in the pod spec, so the rendered spec is identical for every recreation.
//
// retainedFromUID is the UID of the Member that retained the data claim this
// member adopted (annRetainedFromUID, #56), or empty. It stands in for the
// Member's own replaced-from annotation when that is missing, so a successor
// recreated without it still keeps its predecessor's retained data.
func memberPod(m *memberv1alpha1.Member, dataWiped bool, clientNodePort int32, retainedFromUID string) *corev1.Pod {
	clientPort, peerPort := memberPodPorts(m)

	dataVolume := corev1.Volume{Name: dataClaimName}
	nodeSelector := map[string]string{}
	var nodeAffinity *corev1.NodeAffinity
	if m.Spec.Zone != "" {
		nodeSelector[zoneLabel] = m.Spec.Zone
	}
	if memberPVCBacked(m) {
		dataVolume.VolumeSource = corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
				ClaimName: pvcName(m, dataClaimName),
			},
		}
		if m.Spec.Advertisement.NodeName != "" {
			nodeAffinity = &corev1.NodeAffinity{
				PreferredDuringSchedulingIgnoredDuringExecution: []corev1.PreferredSchedulingTerm{{
					Weight: 100,
					Preference: corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{{
						Key: hostnameLabel, Operator: corev1.NodeSelectorOpIn, Values: []string{m.Spec.Advertisement.NodeName},
					}}},
				}},
			}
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
		if m.Spec.Advertisement.NodeName != "" {
			nodeSelector[hostnameLabel] = m.Spec.Advertisement.NodeName
		}
	}
	// The platform restriction of the verified architectures (#15): the
	// control operator stamps spec.verifiedArchitectures with the linux
	// GOARCH values its image+arguments probe verified, and the member
	// pod — the one workload this operator renders for a first start, a
	// restart, a snapshot restore and a replacement alike — may only land
	// on a node of one of them. The narrowest native representation is
	// used: a single architecture lands as kubernetes.io/os=linux and
	// kubernetes.io/arch entries of the nodeSelector, ANDed with the zone
	// and the hostname pin above; a set of architectures needs a
	// match-any In expression, which only node affinity can say, so it
	// lands as a required affinity with exactly one term — the only
	// OR-ed term in the render, so every term a node can match on still
	// enforces the restriction. The os entry is part of the enforcement:
	// a windows node reports the same GOARCH label. A member without the
	// field — the legacy render — gets none of this: nothing is
	// defaulted into it.
	if archs := m.Spec.VerifiedArchitectures; len(archs) > 0 {
		nodeSelector[osLabel] = "linux"
		if len(archs) == 1 {
			nodeSelector[archLabel] = archs[0]
		} else {
			archSelector := &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{
				MatchExpressions: []corev1.NodeSelectorRequirement{{
					Key: archLabel, Operator: corev1.NodeSelectorOpIn,
					Values: slices.Sorted(slices.Values(archs)),
				}},
			}}}
			if nodeAffinity == nil {
				nodeAffinity = &corev1.NodeAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: archSelector,
				}
			} else {
				nodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution = archSelector
			}
		}
	}
	if len(nodeSelector) == 0 {
		nodeSelector = nil
	}

	// The static flags: everything that does not name the adopted address.
	etcdArgs := []string{
		fmt.Sprintf("--name=%s", m.Spec.MemberName),
		fmt.Sprintf("--data-dir=%s", memberData),
		fmt.Sprintf("--listen-client-urls=https://0.0.0.0:%d", clientPort),
		fmt.Sprintf("--listen-peer-urls=https://0.0.0.0:%d", peerPort),
		fmt.Sprintf("--initial-cluster-token=%s", m.Spec.InitialClusterToken),
		// etcd client mTLS (ADR-0003)
		fmt.Sprintf("--cert-file=%s/tls.crt", serverCert),
		fmt.Sprintf("--key-file=%s/tls.key", serverCert),
		fmt.Sprintf("--trusted-ca-file=%s/ca.crt", caCertDir),
		"--client-cert-auth=true",
		// etcd peer mTLS (ADR-0003); --peer-auto-tls prohibited. The peer
		// listener verifies the client certificate's SANs against the
		// connection's source address: the Service is Local, so the source
		// is the dialing member's node IP (cross-plane, SNATed) or its own
		// pod IP (same-plane pod-to-pod) — both certificate SANs (#42,
		// ND12; ADR-0036).
		fmt.Sprintf("--peer-cert-file=%s/tls.crt", serverCert),
		fmt.Sprintf("--peer-key-file=%s/tls.key", serverCert),
		fmt.Sprintf("--peer-trusted-ca-file=%s/ca.crt", caCertDir),
		"--peer-client-cert-auth=true",
	}

	// The legacy resources: what every member ran before an effective
	// configuration existed (#15). A Member without one keeps them — and
	// the whole rendered spec — byte for byte, so a member-operator
	// upgrade drifts nothing.
	resources := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("100m"),
			corev1.ResourceMemory: resource.MustParse("256Mi"),
		},
	}
	priorityClassName := ""
	var automountToken *bool
	// The effective workload configuration (#15): the canonical tuning
	// flags, the resolved requests (and optional limits) and the pod's
	// priority, on every launch — bootstrap, restore, restart and
	// replacement alike, because they are static container args. The
	// config is immutable, so this never drifts a standing pod; it shapes
	// the next one.
	if cfg := m.Spec.EffectiveConfig; cfg != nil {
		resolved := effectiveconfig.Resolve(cfg)
		etcdArgs = append(etcdArgs, resolved.EtcdArgs()...)
		resources = resolved.Resources()
		priorityClassName = resolved.PriorityClassName
		// A tuned member also opts out of the service-account token the
		// ServiceAccount admission plugin would otherwise project into the
		// pod: etcd serves its peers and clients over its own mTLS and
		// reads nothing from the Kubernetes API, so the credential is pure
		// exposure. A legacy member keeps the zero value — nil — so its
		// rendered spec, and podTemplateHash with it, stays byte for byte
		// what an older operator rendered (#15 RM).
		automountToken = new(false)
	}

	wiped := "true"
	if !dataWiped {
		wiped = "false"
	}
	annotations := map[string]string{
		dataWipedAnnotation: wiped,
		memberUIDAnnotation: string(m.UID),
	}
	// The replaced-from UID rides along so the data wipe can recognise the
	// retained data of the Member this one replaces (#42, ND1/ND2). The
	// Member's own annotation wins; the retained claim's record is the
	// fallback (#56). Annotations are outside podTemplateHash.
	replacedFrom := m.Annotations[memberv1alpha1.AnnotationReplacedFrom]
	if replacedFrom == "" {
		replacedFrom = retainedFromUID
	}
	if replacedFrom != "" {
		annotations[memberv1alpha1.AnnotationReplacedFrom] = replacedFrom
	}
	// A rollback successor's second retained-data owner (#15): the UID the
	// failed successor replaced, whose marker the retained data still
	// carries when the failed successor's pod never ran.
	if of := m.Annotations[annRetainedDataOf]; of != "" {
		annotations[annRetainedDataOf] = of
	}

	volumes := []corev1.Volume{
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
			Name: "bootstrap",
			VolumeSource: corev1.VolumeSource{
				ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: bootstrapConfigMapName(m)},
				},
			},
		},
		dataVolume,
	}
	volumeMounts := []corev1.VolumeMount{
		{Name: "ca", MountPath: caCertDir, ReadOnly: true},
		{Name: "server", MountPath: serverCert, ReadOnly: true},
		{Name: "bootstrap", MountPath: bootstrapDir, ReadOnly: true},
		{Name: "data", MountPath: memberData},
	}
	env := []corev1.EnvVar{
		{Name: "ETCDCTL_API", Value: "3"},
		nodeIPEnv(),
	}
	// A member created to restore a snapshot (#6, ADR-0055) mounts the
	// restore Secret — optional, because the control operator deletes it
	// once the restore has succeeded, and a required volume would then
	// wedge every restart and drift the rendered spec — and carries
	// RESTORE_EXPECTED so the gate fails closed: it waits for the URL file
	// rather than booting an empty database while the Secret does not
	// exist yet. The env var stays for the member's life (spec.restore is
	// immutable), and once member/snap/db exists the gate skips the
	// restore, so the wait only ever guards the first start.
	if m.Spec.Restore.SecretName != "" {
		volumes = append(volumes, corev1.Volume{
			Name: restoreVolumeName,
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{
					SecretName: m.Spec.Restore.SecretName,
					Optional:   new(true),
				},
			},
		})
		volumeMounts = append(volumeMounts, corev1.VolumeMount{
			Name: restoreVolumeName, MountPath: restoreDir, ReadOnly: true,
		})
		env = append(env, corev1.EnvVar{Name: restoreExpectedEnv, Value: restoreExpectedTrue})
	}

	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        m.Spec.MemberName,
			Namespace:   m.Namespace,
			Annotations: annotations,
			Labels:      memberLabels(m),
		},
		Spec: corev1.PodSpec{
			DNSPolicy:                    corev1.DNSClusterFirst,
			NodeSelector:                 nodeSelector,
			Affinity:                     &corev1.Affinity{NodeAffinity: nodeAffinity, PodAntiAffinity: memberAntiAffinity()},
			PriorityClassName:            priorityClassName,
			AutomountServiceAccountToken: automountToken,
			// The etcd-version stamp is the FIRST init container (#44), the
			// data wipe the second (#4) — founders and joiners alike.
			InitContainers: []corev1.Container{
				etcdVersionInit(m.Spec.Image),
				dataWipeInitContainer(m.Spec.Image, m.Annotations[annRetainedDataOf] != ""),
			},
			Volumes: volumes,
			Containers: []corev1.Container{{
				Name:         etcdContainer,
				Image:        m.Spec.Image,
				Command:      []string{etcdbinary.ShBin, "-c", gateScript, etcdContainer},
				Args:         etcdArgs,
				Env:          env,
				VolumeMounts: volumeMounts,
				Resources:    resources,
				ReadinessProbe: &corev1.Probe{
					ProbeHandler: corev1.ProbeHandler{
						Exec: &corev1.ExecAction{
							// Probe the advertised address: the member cert
							// covers the node IP (its SAN), which every peer
							// and client uses — 127.0.0.1 is not necessarily
							// in the SANs. The pod does not carry the address,
							// so the probe reads the node IP the gate compared
							// it with.
							Command: []string{etcdbinary.ShBin, "-c", fmt.Sprintf(
								`exec %s --endpoints="https://${NODE_IP}:%d" --cacert=%s/ca.crt --cert=%s/tls.crt --key=%s/tls.key endpoint health`,
								etcdbinary.EtcdctlBin, clientNodePort, caCertDir, serverCert, serverCert)},
						},
					},
					PeriodSeconds: 5,
					// The OpenShift etcd image's etcdctl runs under the
					// strict-FIPS Go runtime; a TLS handshake plus the
					// linearized health read can exceed the probe's 1s
					// default on a legacy member's 100m CPU request (#16).
					TimeoutSeconds: 5,
				},
			}},
		},
	}
}

// nodeIPEnv is the pod's own node IP through the downward API: what the gate
// compares the adopted address with and the readiness probe dials.
func nodeIPEnv() corev1.EnvVar {
	return corev1.EnvVar{
		Name: "NODE_IP",
		ValueFrom: &corev1.EnvVarSource{
			FieldRef: &corev1.ObjectFieldSelector{FieldPath: "status.hostIP"},
		},
	}
}

// memberAntiAffinity is the soft spread: a member pod prefers a node that
// hosts no other member pod, of any quorum. etcd is fsync-sensitive, so
// spreading matters, but without node selection by the control operator a hard
// cap cannot be enforced; the scheduler's preference (and Karpenter, which
// honours preferred terms) is the mechanism.
func memberAntiAffinity() *corev1.PodAntiAffinity {
	return &corev1.PodAntiAffinity{
		PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{{
			Weight: 100,
			PodAffinityTerm: corev1.PodAffinityTerm{
				LabelSelector: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{
					Key: labelMember, Operator: metav1.LabelSelectorOpExists,
				}}},
				NamespaceSelector: &metav1.LabelSelector{},
				TopologyKey:       hostnameLabel,
			},
		}},
	}
}

// etcdVersionInit is the etcd-version stamp (#44, ADR-0042): the FIRST
// init container of every member pod, founder and joiner alike, ahead of
// the data wipe. It executes the operand image's own etcd binary with
// etcdbinary.VersionCommand, so the measured version lands in the
// container's termination message, where updateStatus reads it without
// needing pod logs. It mounts no volume and reads nothing from the pod's
// environment: measuring the binary is its whole job. Init-container
// changes are excluded from podTemplateHash (#48), so this container
// lands on a standing fleet without restarting a single member.
//
// If `etcd --version` fails — a corrupt or wrong image — the init
// container crash-loops and the member never starts. That is the intended
// fail-closed shape: a member whose version cannot be measured is a
// member that does not run.
func etcdVersionInit(image string) corev1.Container {
	return corev1.Container{
		Name:    etcdVersionContainer,
		Image:   image,
		Command: etcdbinary.VersionCommand,
		// File (the API default, made explicit): the command writes the
		// version output to /dev/termination-log and that file is the
		// message updateStatus parses.
		TerminationMessagePolicy: "File",
		Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("10m"),
				corev1.ResourceMemory: resource.MustParse("32Mi"),
			},
		},
	}
}

// dataWipeScript is the data wipe's decision, run under sh -ec. It keeps
// the data dir when the data is this member's — a later pod (data-wiped
// "true"), a re-run of the first pod's init container after a node reboot
// (the marker names this Member), the retained data of the Member this one
// replaced (the marker names the replaced-from UID), the retained data a
// rollback successor's failed predecessor never ran on (the marker names
// the retained-data-of UID, #15), or a replaced member whose predecessor
// predates the marker (no marker, but an etcd member directory and a
// replaced-from UID) — and wipes everything else. Either way it leaves
// this Member's UID as the marker.
const dataWipeScript = `marker="${MEMBER_DATA_DIR}/` + wipeMarker + `"
cur="$(cat "${marker}" 2>/dev/null || true)"
keep=0
if [ "${MEMBER_DATA_WIPED}" = "true" ]; then
  keep=1
elif [ -n "${cur}" ] && [ "${cur}" = "${MEMBER_UID}" ]; then
  keep=1
elif [ -n "${MEMBER_REPLACED_FROM}" ] && [ "${cur}" = "${MEMBER_REPLACED_FROM}" ]; then
  keep=1
elif [ -n "${MEMBER_RETAINED_DATA_OF}" ] && [ "${cur}" = "${MEMBER_RETAINED_DATA_OF}" ]; then
  keep=1
elif [ -n "${MEMBER_REPLACED_FROM}" ] && [ ! -f "${marker}" ] && [ -d "${MEMBER_DATA_DIR}/member" ]; then
  keep=1
fi
if [ "${keep}" = "1" ]; then
  echo "member data already initialized; keeping ${MEMBER_DATA_DIR}"
else
  find "${MEMBER_DATA_DIR}" -mindepth 1 -delete
  echo "wiped stale member data in ${MEMBER_DATA_DIR}"
fi
printf '%s' "${MEMBER_UID}" > "${marker}"`

// dataWipeInitContainer renders the member-scoped stale-data wipe: the
// second init container of EVERY member pod, founder and joiner alike (#16,
// generalised to founders by #4). A member must not boot onto data left
// behind by a previous membership: etcd ignores the --initial-* flags
// whenever a data dir exists and would resume a dead member ID (ADR-0019),
// and a founder on a stale hostPath dir would resume a dead cluster. No
// cleaner pod clears a hostPath member's data at deletion, so this is where
// stale data goes.
//
// It runs on the operand image itself (it ships sh and find), mounts only
// the member's own data volume — never a parent directory — and sets no
// securityContext: it runs as whatever the pod's admission assigns, so a
// PVC-backed member admits under OpenShift's restricted-v2 SCC.
//
// The wipe fires only for the FIRST pod created for the Member
// (dataWipedAnnotation, through the downward API) AND only while the data
// dir does not carry this Member's UID marker (memberUIDAnnotation): the
// annotation alone is fixed at pod creation, so a node reboot — which
// recreates the sandbox and re-runs init containers of the SAME pod — would
// wipe an initialised member. The marker of the Member this one replaced
// (memberv1alpha1.AnnotationReplacedFrom, #42 ND1/ND2; or the retained
// claim's annRetainedFromUID, #56) counts as this Member's own: an in-place
// successor restarts on its predecessor's retained data, and wiping it would
// break the retention contract. A replaced member whose data predates the
// marker (no marker, etcd's member directory present) is kept as well. Every
// run, wipe or keep, leaves the marker. See dataWipeScript.
//
// retainedDataOf adds MEMBER_RETAINED_DATA_OF only for a Member that carries
// annRetainedDataOf (an in-place rollback's successor, #15); every other
// Member's init container is the same as before that annotation existed.
func dataWipeInitContainer(image string, retainedDataOf bool) corev1.Container {
	env := []corev1.EnvVar{
		{Name: "MEMBER_DATA_DIR", Value: memberData},
		annotationEnv("MEMBER_DATA_WIPED", dataWipedAnnotation),
		annotationEnv("MEMBER_UID", memberUIDAnnotation),
		annotationEnv("MEMBER_REPLACED_FROM", memberv1alpha1.AnnotationReplacedFrom),
	}
	if retainedDataOf {
		env = append(env, annotationEnv("MEMBER_RETAINED_DATA_OF", annRetainedDataOf))
	}
	return corev1.Container{
		Name:         dataWipeContainer,
		Image:        image,
		Command:      []string{etcdbinary.ShBin, "-ec", dataWipeScript},
		Env:          env,
		VolumeMounts: []corev1.VolumeMount{{Name: dataClaimName, MountPath: memberData}},
		Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("10m"),
				corev1.ResourceMemory: resource.MustParse("32Mi"),
			},
		},
	}
}

// annotationEnv exposes one pod annotation to a container through the
// downward API.
func annotationEnv(name, annotation string) corev1.EnvVar {
	return corev1.EnvVar{
		Name: name,
		ValueFrom: &corev1.EnvVarSource{
			FieldRef: &corev1.ObjectFieldSelector{
				FieldPath: fmt.Sprintf("metadata.annotations['%s']", annotation),
			},
		},
	}
}

// SetupWithManager sets up the controller with the Manager.
func (r *MemberReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Recorder == nil {
		// core/v1 Events on purpose: the harness asserts membership records with
		// `kubectl get events` (readvertise.sh, replace.sh), which reads core/v1
		// only. The events.k8s.io/v1 migration changes that surface and is its
		// own change, tracked on #30.
		r.Recorder = mgr.GetEventRecorderFor("member-controller") //nolint:staticcheck // EventRecorder v1 migration is #30.
	}
	if r.APIReader == nil {
		r.APIReader = mgr.GetAPIReader()
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&memberv1alpha1.Member{}).
		Owns(&corev1.Pod{}).
		Owns(&corev1.Service{}).
		Owns(&corev1.ConfigMap{}).
		Owns(&corev1.PersistentVolumeClaim{}).
		Named("member").
		Complete(r)
}

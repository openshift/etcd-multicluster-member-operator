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
	"fmt"
	"path"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
)

const (
	// dataCleanupFinalizer holds a Member until its data has been removed:
	// hostPath data outlives the pod and the CR, and stale data poisons a
	// later member on the same node (ADR-0016/0019). A PVC-backed member's
	// data is its claim, so cleanup deletes the claim instead of wiping a
	// host path.
	dataCleanupFinalizer = "etcd-multicluster.managed.openshift.io/data-cleanup"

	// annRetainedFor and annRetainedAt mark a claim retained through its
	// Member's deletion (#42): retained-for carries the Member's
	// <namespace>/<name> — the identity the successor Member that adopts
	// the claim will carry — and retained-at the retention time, which the
	// retention sweep reads to collect a claim no successor ever adopted.
	annRetainedFor = "etcd-multicluster.managed.openshift.io/retained-for"
	annRetainedAt  = "etcd-multicluster.managed.openshift.io/retained-at"

	// cleanupTimeout bounds the wait for the cleaner pod. Cleanup is best
	// effort: a node that is down must not block the Member — and with it
	// the namespace, and the Dataplane's finalizer — forever. A rejoining
	// member still wipes stale data itself (joinWipeInitContainers).
	cleanupTimeout = 5 * time.Minute
	cleanupPoll    = 3 * time.Second

	labelCleanup = "etcd-multicluster.managed.openshift.io/data-cleanup"
	annCleanupOf = "etcd-multicluster.managed.openshift.io/cleanup-of"
	cleanupMount = "/data"
)

// cleanupPodName names the cleaner pod for a Member. The pod lives in the
// operator's namespace, not the Member's: the Member is being deleted
// along with its namespace, and a terminating namespace refuses new pods.
func cleanupPodName(m *memberv1alpha1.Member) string {
	sum := sha256.Sum256([]byte(m.Namespace + "/" + m.Name))
	name := m.Name
	if len(name) > 40 {
		name = name[:40]
	}
	return fmt.Sprintf("wipe-%s-%s", strings.TrimRight(name, "-."), hex.EncodeToString(sum[:4]))
}

// memberDataDirOf is the host path the member's pod mounts as its data.
func memberDataDirOf(m *memberv1alpha1.Member) string {
	if m.Spec.DataDir != "" {
		return m.Spec.DataDir
	}
	return memberv1alpha1.DefaultDataDir(m.Spec.QuorumName, m.Spec.MemberName)
}

// cleanupTarget decides what the cleaner pod mounts and runs. Under the
// default root it mounts only that root and removes the member's whole
// directory plus the cluster directory once empty, leaving nothing behind.
// For a custom dataDir it mounts exactly the directory the member used
// and clears its contents (the parent is not ours to remove).
func cleanupTarget(dataDir string) (hostPath, script string, env []corev1.EnvVar) {
	clean := path.Clean(dataDir)
	root := memberv1alpha1.DefaultDataRoot + "/"
	if rel := strings.TrimPrefix(clean, root); rel != clean && rel != "" && !strings.Contains(rel, "..") {
		return memberv1alpha1.DefaultDataRoot,
			`rm -rf "${MOUNT}/${REL}"` + "\n" +
				`rmdir "${MOUNT}/$(dirname "${REL}")" 2>/dev/null || true`,
			[]corev1.EnvVar{{Name: "MOUNT", Value: cleanupMount}, {Name: "REL", Value: rel}}
	}
	return clean, `find "${MOUNT}" -mindepth 1 -delete`,
		[]corev1.EnvVar{{Name: "MOUNT", Value: cleanupMount}}
}

// cleanupPod renders the cleaner: a root pod pinned to the member's node
// that removes the member's data through a hostPath mount, using the
// operand image (it has sh, rm and find and runs as root; no separate
// image enters the supply chain).
func cleanupPod(m *memberv1alpha1.Member, namespace string) *corev1.Pod {
	hostPath, script, env := cleanupTarget(memberDataDirOf(m))
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      cleanupPodName(m),
			Namespace: namespace,
			Labels: map[string]string{
				"app.kubernetes.io/name":       "etcd-member-cleanup",
				"app.kubernetes.io/managed-by": "etcd-multicluster-member-operator",
				labelCleanup:                   "true",
			},
			Annotations: map[string]string{annCleanupOf: m.Namespace + "/" + m.Name},
		},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			NodeSelector:  map[string]string{"kubernetes.io/hostname": cleanupNode(m)},
			Containers: []corev1.Container{{
				Name:    "wipe",
				Image:   m.Spec.Image,
				Command: []string{"/usr/bin/sh", "-ec", script},
				Env:     env,
				SecurityContext: &corev1.SecurityContext{
					RunAsUser: new(int64(0)),
				},
				VolumeMounts: []corev1.VolumeMount{{Name: dataClaimName, MountPath: cleanupMount}},
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("10m"),
						corev1.ResourceMemory: resource.MustParse("32Mi"),
					},
				},
			}},
			Volumes: []corev1.Volume{{
				Name:         dataClaimName,
				VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: hostPath}},
			}},
		},
	}
}

// cleanupNode is the node holding a hostPath member's data: its adopted node,
// else the node its pod was last observed on (a member deleted before its
// address was adopted still had its pod scheduled, and its data directory
// created there). Empty when the pod was never scheduled.
func cleanupNode(m *memberv1alpha1.Member) string {
	if m.Spec.Advertisement.NodeName != "" {
		return m.Spec.Advertisement.NodeName
	}
	return m.Status.NodeName
}

// finalize runs while the Member is being deleted: stop the member pod
// (nothing may write the data dir during the wipe), wipe the data from the
// node with a cleaner pod — or, for a PVC-backed member, delete its claims
// — then release the Member. A member whose spec.retainData latch is set
// keeps its data instead (see step 2), so a successor Member of the same
// name can restart on it. It never recreates the member pod.
func (r *MemberReconciler) finalize(ctx context.Context, m *memberv1alpha1.Member) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	// 1. The member pod must be gone first; its Service is removed with
	// it so the NodePort stops answering immediately.
	var pod corev1.Pod
	err := r.Get(ctx, types.NamespacedName{Namespace: m.Namespace, Name: m.Spec.MemberName}, &pod)
	switch {
	case err == nil:
		if pod.DeletionTimestamp.IsZero() {
			if err := r.Delete(ctx, &pod); client.IgnoreNotFound(err) != nil {
				return ctrl.Result{}, err
			}
		}
		if err := r.deleteMemberService(ctx, m); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: cleanupPoll}, nil
	case !apierrors.IsNotFound(err):
		return ctrl.Result{}, err
	}
	if err := r.deleteMemberService(ctx, m); err != nil {
		return ctrl.Result{}, err
	}

	// 2. Retention (#42): the control operator set spec.retainData
	// immediately before deleting this member, so the data must outlive it.
	// A PVC-backed member's claims are stripped of their owner references
	// (garbage collection would otherwise delete them with the Member) and
	// annotated for the successor and the sweep; a hostPath member's data
	// directory is simply left on its node — no cleaner pod. Either way a
	// DataRetained event is recorded and the Member is released.
	if m.Spec.RetainData {
		if memberPVCBacked(m) {
			if err := r.retainMemberPVCs(ctx, m); err != nil {
				return ctrl.Result{}, err
			}
			r.record(m, "Normal", "DataRetained", fmt.Sprintf(
				"Retained member PVCs %s for successor %s/%s",
				strings.Join(retainedClaimNames(m), ", "), m.Namespace, m.Name))
		} else if node := cleanupNode(m); node != "" {
			r.record(m, "Normal", "DataRetained", fmt.Sprintf(
				"Retained member data %s on node %s", memberDataDirOf(m), node))
		} else {
			r.record(m, "Normal", "DataRetained", fmt.Sprintf(
				"Retained member data %s", memberDataDirOf(m)))
		}
		return r.release(ctx, m)
	}

	// 3. A PVC-backed member's data is a claim, not a host path: delete the
	// claims and release. No cleaner pod and no root — the node holds
	// nothing of the member's, so there is nothing to look up there either.
	// The claim's volume is reclaimed asynchronously by the storage layer,
	// so the finalizer requests the deletes rather than waiting on them; the
	// claims are owner-referenced, so garbage collection finishes the job if
	// a delete is still in flight. The join wipe in the member pod is
	// unaffected: it clears the claim through the same in-pod mount (B3).
	if memberPVCBacked(m) {
		if err := r.deleteMemberPVCs(ctx, m); err != nil {
			return ctrl.Result{}, err
		}
		r.record(m, "Normal", "DataCleaned", "Deleted member PVCs")
		return r.release(ctx, m)
	}

	// 4. A member whose pod never ran has no data on any node, and a node
	// that no longer exists took its data with it.
	nodeName := cleanupNode(m)
	if nodeName == "" {
		r.record(m, "Normal", "DataCleanupSkipped", "Member was never scheduled; nothing to clean")
		return r.release(ctx, m)
	}
	var node corev1.Node
	if err := r.Get(ctx, types.NamespacedName{Name: nodeName}, &node); apierrors.IsNotFound(err) {
		r.record(m, "Normal", "DataCleanupSkipped",
			fmt.Sprintf("Node %s no longer exists; nothing to clean", nodeName))
		return r.release(ctx, m)
	} else if err != nil {
		return ctrl.Result{}, err
	}

	// 5. The cleaner pod.
	key := types.NamespacedName{Namespace: r.cleanupNamespace(m), Name: cleanupPodName(m)}
	var cleaner corev1.Pod
	err = r.Get(ctx, key, &cleaner)
	if apierrors.IsNotFound(err) {
		if err := r.Create(ctx, cleanupPod(m, key.Namespace)); err != nil && !apierrors.IsAlreadyExists(err) {
			return ctrl.Result{}, err
		}
		log.Info("Started member data cleanup", "pod", key, "dataDir", memberDataDirOf(m))
		return ctrl.Result{RequeueAfter: cleanupPoll}, nil
	}
	if err != nil {
		return ctrl.Result{}, err
	}

	switch {
	case cleaner.Status.Phase == corev1.PodSucceeded:
		if err := r.Delete(ctx, &cleaner); client.IgnoreNotFound(err) != nil {
			return ctrl.Result{}, err
		}
		r.record(m, "Normal", "DataCleaned", fmt.Sprintf("Removed member data %s", memberDataDirOf(m)))
		return r.release(ctx, m)
	case time.Since(cleaner.CreationTimestamp.Time) > cleanupTimeout:
		_ = r.Delete(ctx, &cleaner)
		r.record(m, "Warning", "DataCleanupAbandoned",
			fmt.Sprintf("Cleaner %s did not finish in %s; member data may remain at %s on node %s",
				key.Name, cleanupTimeout, memberDataDirOf(m), nodeName))
		log.Info("Member data cleanup abandoned", "pod", key, "phase", cleaner.Status.Phase)
		return r.release(ctx, m)
	case cleaner.Status.Phase == corev1.PodFailed:
		// Retry with a fresh pod until the timeout.
		if err := r.Delete(ctx, &cleaner); client.IgnoreNotFound(err) != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{RequeueAfter: cleanupPoll}, nil
}

// deleteMemberService removes the per-member NodePort Service. A Service
// has no finalizers of its own, so the delete is synchronous.
func (r *MemberReconciler) deleteMemberService(ctx context.Context, m *memberv1alpha1.Member) error {
	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: m.Namespace, Name: m.Spec.MemberName}}
	if err := r.Delete(ctx, svc); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}

// deleteMemberPVCs requests deletion of the member's data claims. Deleting a
// claim releases its volume through the storage class's reclaim policy; that
// reclamation runs asynchronously (PV controller and CSI driver), so this
// only requests it. Claims are owner-referenced to the Member, so garbage
// collection removes any whose delete is still in flight.
func (r *MemberReconciler) deleteMemberPVCs(ctx context.Context, m *memberv1alpha1.Member) error {
	for i := range m.Spec.VolumeClaimTemplates {
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: m.Namespace,
				Name:      pvcName(m, m.Spec.VolumeClaimTemplates[i].Name),
			},
		}
		if err := r.Delete(ctx, pvc); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

// retainedClaimNames lists the claim names retention annotates, for the
// DataRetained event.
func retainedClaimNames(m *memberv1alpha1.Member) []string {
	names := make([]string, 0, len(m.Spec.VolumeClaimTemplates))
	for i := range m.Spec.VolumeClaimTemplates {
		names = append(names, pvcName(m, m.Spec.VolumeClaimTemplates[i].Name))
	}
	return names
}

// retainMemberPVCs keeps the member's data claims alive through the
// Member's deletion (#42). Per claim: the owner references are cleared —
// garbage collection would otherwise delete the claim once the Member is
// gone — and the retention annotations are set, so the successor Member of
// the same name can adopt the claim (ensurePVCs) and the retention sweep
// can collect it if no successor ever comes. The patch carries the claim's
// resource version (optimistic lock), so a claim recreated under the same
// name is never annotated by mistake. A claim whose deletion was already
// requested cannot be rescued and is skipped.
func (r *MemberReconciler) retainMemberPVCs(ctx context.Context, m *memberv1alpha1.Member) error {
	retainedAt := time.Now().UTC().Format(time.RFC3339)
	for i := range m.Spec.VolumeClaimTemplates {
		var claim corev1.PersistentVolumeClaim
		key := types.NamespacedName{
			Namespace: m.Namespace,
			Name:      pvcName(m, m.Spec.VolumeClaimTemplates[i].Name),
		}
		err := r.Get(ctx, key, &claim)
		if apierrors.IsNotFound(err) {
			continue // the member never got its claim; nothing to retain
		}
		if err != nil {
			return err
		}
		if !claim.DeletionTimestamp.IsZero() {
			continue // a delete already requested cannot be taken back
		}
		base := claim.DeepCopy()
		if claim.Annotations == nil {
			claim.Annotations = map[string]string{}
		}
		claim.Annotations[annRetainedFor] = m.Namespace + "/" + m.Name
		claim.Annotations[annRetainedAt] = retainedAt
		claim.OwnerReferences = nil
		if err := r.Patch(ctx, &claim, client.MergeFromWithOptions(base,
			client.MergeFromWithOptimisticLock{})); client.IgnoreNotFound(err) != nil {
			return err
		}
	}
	return nil
}

// release removes the finalizer.
func (r *MemberReconciler) release(ctx context.Context, m *memberv1alpha1.Member) (ctrl.Result, error) {
	if controllerutil.RemoveFinalizer(m, dataCleanupFinalizer) {
		if err := r.Update(ctx, m); client.IgnoreNotFound(err) != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{}, nil
}

// cleanupNamespace is where cleaner pods run.
func (r *MemberReconciler) cleanupNamespace(m *memberv1alpha1.Member) string {
	if r.CleanupNamespace != "" {
		return r.CleanupNamespace
	}
	return m.Namespace
}

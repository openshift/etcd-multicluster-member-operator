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
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

const (
	// dataCleanupFinalizer holds a Member until its pod has stopped and, for
	// a PVC-backed member, its claims have been deleted or retained: nothing
	// may write the data while its fate is decided. A hostPath member's data
	// is left on its node; the next member pod using that path wipes stale
	// data at start (dataWipeInitContainer), so no cleaner pod runs.
	dataCleanupFinalizer = "etcd-multicluster.managed.openshift.io/data-cleanup"

	// annRetainedFor and annRetainedAt mark a claim retained through its
	// Member's deletion (#42): retained-for carries the Member's
	// <namespace>/<name> — the identity the successor Member that adopts
	// the claim will carry — and retained-at the retention time, which the
	// retention sweep reads to collect a claim no successor ever adopted.
	annRetainedFor = "etcd-multicluster.managed.openshift.io/retained-for"
	annRetainedAt  = "etcd-multicluster.managed.openshift.io/retained-at"

	// annRetainedFromUID records the UID of the Member that retained the
	// claim (#56). The successor's pod carries it as its replaced-from UID
	// when the successor Member itself carries none, so the data wipe keeps
	// the retained data even if the successor was recreated without its
	// replaced-from annotation. It stays on the claim until the successor's
	// pod exists, so a failed pod create cannot lose it.
	annRetainedFromUID = "etcd-multicluster.managed.openshift.io/retained-from-uid"

	// annRetainedDataOf, on a Member, names the UID of the member whose
	// retained data this Member may ALSO keep (#15): control stamps it on
	// the successor of an in-place ROLLBACK — the UID the failed successor
	// replaced — because a failed successor whose pod never ran never
	// re-marked the retained data, which still carries the original
	// predecessor's marker. The member's pod carries it for the data wipe,
	// which keeps data marked with exactly that UID; any other data is wiped
	// as before.
	annRetainedDataOf = "etcd-multicluster.managed.openshift.io/retained-data-of"

	// cleanupPoll is the requeue interval while the member pod stops.
	cleanupPoll = 3 * time.Second
)

// memberDataDirOf is the host path the member's pod mounts as its data.
func memberDataDirOf(m *memberv1alpha1.Member) string {
	if m.Spec.DataDir != "" {
		return m.Spec.DataDir
	}
	return memberv1alpha1.DefaultDataDir(m.Spec.QuorumName, m.Spec.MemberName)
}

// finalize runs while the Member is being deleted: stop the member pod
// (nothing may write the data while its fate is decided), then delete a
// PVC-backed member's claims — or retain them, when the spec.retainData
// latch is set, so a successor Member of the same name restarts on them —
// and release the Member. A hostPath member's data directory is left on its
// node either way: no root cleaner pod runs (#4); the next member pod using
// the path wipes data it does not recognise at start (dataWipeInitContainer).
// It never recreates the member pod.
func (r *MemberReconciler) finalize(ctx context.Context, m *memberv1alpha1.Member) (ctrl.Result, error) {
	// 1. The member pod must be gone first; its Service is removed with
	// it so the NodePort stops answering immediately.
	var pod corev1.Pod
	err := r.Get(ctx, types.NamespacedName{Namespace: m.Namespace, Name: m.Spec.MemberName}, &pod)
	switch {
	case err == nil && !podControlledBy(&pod, m):
		// A same-name pod this Member does not control (#15) is never
		// deleted here, and the Member is not released past it: whether it
		// writes this member's data cannot be known, so the data's fate is
		// not decided while it stands. A previous incarnation's pod goes
		// with its owner; anything else needs a human. Nothing else is
		// touched — not the Service, not the claims.
		r.record(m, "Warning", reasonPodOwnershipUnknown, fmt.Sprintf(
			"Deletion of Member %s/%s waits: pod %s carries %s, not this Member (UID %s); it is not deleted, and the data is neither cleaned nor retained until the name is free",
			m.Namespace, m.Name, pod.Name, describeController(&pod), m.UID))
		return ctrl.Result{RequeueAfter: cleanupPoll}, nil
	case err == nil:
		if pod.DeletionTimestamp.IsZero() {
			// UID-preconditioned: the delete lands only on the pod this
			// Member was just proven to control, never a same-name pod
			// that replaced it since the read.
			uid := pod.UID
			if err := r.Delete(ctx, &pod, client.Preconditions{UID: &uid}); client.IgnoreNotFound(err) != nil {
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
	// directory is simply left on its node. Either way a DataRetained event
	// is recorded and the Member is released.
	if m.Spec.RetainData {
		if memberPVCBacked(m) {
			if err := r.retainMemberPVCs(ctx, m); err != nil {
				return ctrl.Result{}, err
			}
			r.record(m, "Normal", "DataRetained", fmt.Sprintf(
				"Retained member PVCs %s for successor %s/%s",
				strings.Join(retainedClaimNames(m), ", "), m.Namespace, m.Name))
			return r.release(ctx, m)
		}
		node := m.Spec.Advertisement.NodeName
		if node == "" {
			node = m.Status.NodeName
		}
		if node != "" {
			r.record(m, "Normal", "DataRetained", fmt.Sprintf(
				"Retained member data %s on node %s", memberDataDirOf(m), node))
		} else {
			r.record(m, "Normal", "DataRetained", fmt.Sprintf(
				"Retained member data %s", memberDataDirOf(m)))
		}
		return r.release(ctx, m)
	}

	// 3. A PVC-backed member's data is a claim: delete the claims and
	// release. The claim's volume is reclaimed asynchronously by the storage
	// layer, so the finalizer requests the deletes rather than waiting on
	// them; the claims are owner-referenced, so garbage collection finishes
	// the job if a delete is still in flight.
	if memberPVCBacked(m) {
		if err := r.deleteMemberPVCs(ctx, m); err != nil {
			return ctrl.Result{}, err
		}
		r.record(m, "Normal", "DataCleaned", "Deleted member PVCs")
		return r.release(ctx, m)
	}

	// 4. A hostPath member's data stays on its node (#4): no cleaner pod, no
	// root, no node lookup. The next member pod on that path wipes data it
	// does not recognise before etcd starts (dataWipeInitContainer).
	r.record(m, "Normal", "DataCleanupSkipped",
		"HostPath data left on node; next member pod wipes stale data on start")
	return r.release(ctx, m)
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
// can collect it if no successor ever comes. The retaining Member's UID
// rides along (annRetainedFromUID, #56) so the successor's data wipe keeps
// the data even when the successor carries no replaced-from annotation. The patch carries the claim's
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
		claim.Annotations[annRetainedFromUID] = string(m.UID)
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

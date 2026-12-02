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
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
)

// deletionGuard wraps the reconciler's client during a Member's deletion: it
// fails any Node read and counts Pod creates, so a test can prove the
// finalizer neither looks up a node nor starts a cleaner pod (#4).
type deletionGuard struct {
	client.Client
	podCreates int
}

func (g *deletionGuard) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*corev1.Node); ok {
		Fail("the deletion finalizer must not read a Node (#4)")
	}
	return g.Client.Get(ctx, key, obj, opts...)
}

func (g *deletionGuard) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if _, ok := obj.(*corev1.Pod); ok {
		g.podCreates++
	}
	return g.Client.Create(ctx, obj, opts...)
}

// drainEvents empties a fake recorder's events into a slice.
func drainEvents(rec *record.FakeRecorder) []string {
	var events []string
	for {
		select {
		case e := <-rec.Events:
			events = append(events, e)
		default:
			return events
		}
	}
}

var _ = Describe("Member deletion", func() {
	ctx := context.Background()

	// deleteMember drives a Member through its finalizer: one reconcile adds
	// the finalizer and creates the pod, the retention latch is set when
	// asked, the Member is deleted, and the guarded reconciler runs until it
	// releases the Member. It returns the guard so the caller can assert no
	// cleaner pod was started.
	deleteMember := func(m *memberv1alpha1.Member, retain bool, rec *record.FakeRecorder) *deletionGuard {
		r := &MemberReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), APIReader: k8sClient, Recorder: rec}
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: keyOf(m)})
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, keyOf(m), m)).To(Succeed())
		Expect(m.Finalizers).To(ContainElement(dataCleanupFinalizer))
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: m.Namespace, Name: m.Spec.MemberName},
			&corev1.Pod{})).To(Succeed())

		if retain {
			m.Spec.RetainData = true
			Expect(k8sClient.Update(ctx, m)).To(Succeed())
		}
		Expect(k8sClient.Delete(ctx, m)).To(Succeed())

		guard := &deletionGuard{Client: k8sClient}
		r.Client = guard
		deadline := time.Now().Add(20 * time.Second)
		for {
			_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: keyOf(m)})
			Expect(err).NotTo(HaveOccurred())
			if apierrors.IsNotFound(k8sClient.Get(ctx, keyOf(m), &memberv1alpha1.Member{})) {
				break
			}
			if time.Now().After(deadline) {
				Fail("Member was not released")
			}
			time.Sleep(100 * time.Millisecond)
		}
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx,
			types.NamespacedName{Namespace: m.Namespace, Name: m.Spec.MemberName}, &corev1.Pod{}))).To(BeTrue(),
			"a deleted Member must not get its pod back")
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx,
			types.NamespacedName{Namespace: m.Namespace, Name: m.Spec.MemberName}, &corev1.Service{}))).To(BeTrue(),
			"the member Service goes with the pod")
		Expect(guard.podCreates).To(BeZero(), "deletion starts no cleaner pod (#4)")
		return guard
	}
	hostPathMember := func(name string) *memberv1alpha1.Member {
		m := fixtureMember("new")
		m.Name, m.Namespace, m.Spec.MemberName = name, testNamespace, name
		m.ResourceVersion = ""
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		return m
	}
	pvcMember := func(name string) *memberv1alpha1.Member {
		m := fixturePVCBackedMember("new")
		m.Name, m.Namespace, m.Spec.MemberName = name, testNamespace, name
		m.ResourceVersion = ""
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		claimKey := types.NamespacedName{Namespace: testNamespace, Name: name + "-data"}
		DeferCleanup(func() {
			_ = k8sClient.Delete(ctx, &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Namespace: claimKey.Namespace, Name: claimKey.Name}})
		})
		return m
	}

	It("stops a hostPath member and releases it without a node lookup or cleaner pod", func() {
		m := hostPathMember("del-host")
		rec := record.NewFakeRecorder(64)
		deleteMember(m, false, rec)

		events := drainEvents(rec)
		Expect(events).To(ContainElement(And(ContainSubstring("DataCleanupSkipped"),
			ContainSubstring("next member pod wipes stale data on start"))))
		Expect(events).NotTo(ContainElement(ContainSubstring("DataCleaned")))
	})

	It("deletes the PVCs of a PVC-backed member and starts no cleaner pod", func() {
		m := pvcMember("del-pvc")
		rec := record.NewFakeRecorder(64)
		deleteMember(m, false, rec)

		var claim corev1.PersistentVolumeClaim
		err := k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: "del-pvc-data"}, &claim)
		if err == nil {
			// envtest has no PV controller to drop the pvc-protection
			// finalizer, so the claim is left terminating; the finalizer's
			// contract is to request the delete, not to wait on the volume.
			Expect(claim.DeletionTimestamp).NotTo(BeNil(), "cleanup must delete the claim")
		} else {
			Expect(apierrors.IsNotFound(err)).To(BeTrue())
		}
		Expect(drainEvents(rec)).To(ContainElement(ContainSubstring("DataCleaned")))
	})

	It("retains the claims of a PVC-backed member with the retaining Member's UID", func() {
		m := pvcMember("del-retain-pvc")
		rec := record.NewFakeRecorder(64)
		deleteMember(m, true, rec)

		var claim corev1.PersistentVolumeClaim
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: "del-retain-pvc-data"},
			&claim)).To(Succeed(), "a retained claim must survive its member")
		Expect(claim.DeletionTimestamp).To(BeNil(), "retention must not request the claim's deletion")
		Expect(claim.OwnerReferences).To(BeEmpty(),
			"a retained claim must not follow its member into deletion")
		Expect(claim.Annotations[annRetainedFor]).To(Equal(testNamespace+"/del-retain-pvc"),
			"the claim names the identity its successor will carry")
		Expect(claim.Annotations[annRetainedFromUID]).To(Equal(string(m.UID)),
			"the claim names the Member whose data it holds (#56)")
		retainedAt, err := time.Parse(time.RFC3339, claim.Annotations[annRetainedAt])
		Expect(err).NotTo(HaveOccurred(), "retained-at is RFC3339")
		Expect(retainedAt).To(BeTemporally("~", time.Now(), time.Minute))

		events := drainEvents(rec)
		Expect(events).To(ContainElement(ContainSubstring("DataRetained")))
		Expect(events).To(ContainElement(ContainSubstring("del-retain-pvc-data")),
			"the event names the retained claims")
	})

	It("retains a hostPath member's data without a cleaner pod", func() {
		m := hostPathMember("del-retain-host")
		rec := record.NewFakeRecorder(64)
		deleteMember(m, true, rec)

		events := drainEvents(rec)
		Expect(events).To(ContainElement(ContainSubstring("DataRetained")))
		Expect(events).To(ContainElement(ContainSubstring(memberDataDirOf(m))),
			"the event names the retained data path")
		Expect(events).To(ContainElement(ContainSubstring(m.Spec.Advertisement.NodeName)),
			"the event names the node holding the data")
	})
})

func keyOf(m *memberv1alpha1.Member) types.NamespacedName {
	return types.NamespacedName{Namespace: m.Namespace, Name: m.Name}
}

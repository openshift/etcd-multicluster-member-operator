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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	crclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

// The member pod's Kubernetes ownership (#15): the reconciler creates the
// pod with the Member as its CONTROLLER ownerReference, and only a pod the
// Member controls — group, kind, name and UID, controller=true — is
// credited (status), counted as "the pod exists" (no recreation, retained
// claim markers cleared) or deleted by the finalizer. A same-name pod of
// any other ownership is reported and left alone: never adopted, credited,
// replaced or deleted.
var _ = Describe("Member pod ownership (#15)", func() {
	ctx := context.Background()

	var recorder *record.FakeRecorder
	BeforeEach(func() { recorder = record.NewFakeRecorder(64) })

	reconcileOnce := func(m *memberv1alpha1.Member) reconcile.Result {
		r := &MemberReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), APIReader: k8sClient, Recorder: recorder}
		res, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: keyOf(m)})
		Expect(err).NotTo(HaveOccurred())
		return res
	}
	getMember := func(m *memberv1alpha1.Member) *memberv1alpha1.Member {
		var live memberv1alpha1.Member
		Expect(k8sClient.Get(ctx, keyOf(m), &live)).To(Succeed())
		return &live
	}
	podKey := func(m *memberv1alpha1.Member) types.NamespacedName {
		return types.NamespacedName{Namespace: m.Namespace, Name: m.Spec.MemberName}
	}
	getPod := func(m *memberv1alpha1.Member) *corev1.Pod {
		var pod corev1.Pod
		Expect(k8sClient.Get(ctx, podKey(m), &pod)).To(Succeed())
		return &pod
	}
	podRunning := func(m *memberv1alpha1.Member) *metav1.Condition {
		return meta.FindStatusCondition(getMember(m).Status.Conditions, conditionPodRunning)
	}
	cleanup := func(m *memberv1alpha1.Member) {
		var live memberv1alpha1.Member
		if err := k8sClient.Get(ctx, keyOf(m), &live); err == nil {
			live.Finalizers = nil
			_ = k8sClient.Update(ctx, &live)
			_ = k8sClient.Delete(ctx, &live)
		}
		_ = k8sClient.Delete(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: m.Namespace, Name: m.Spec.MemberName}},
			crclient.GracePeriodSeconds(0))
		_ = k8sClient.Delete(ctx, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: m.Namespace, Name: m.Spec.MemberName}})
	}
	// squat creates a same-name pod with the given owner references before
	// the Member's first reconcile.
	squat := func(m *memberv1alpha1.Member, owners []metav1.OwnerReference) *corev1.Pod {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: m.Namespace, Name: m.Spec.MemberName, OwnerReferences: owners,
				Labels: memberLabels(m), // labels alone never prove ownership
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: etcdContainer, Image: fixtureImage}}},
		}
		Expect(k8sClient.Create(ctx, pod)).To(Succeed())
		return pod
	}
	type foreignCase struct {
		name   string
		member string
		owners func(m *memberv1alpha1.Member) []metav1.OwnerReference
	}
	foreignCases := []foreignCase{
		{"no owner at all", "own-squat-unowned", func(*memberv1alpha1.Member) []metav1.OwnerReference { return nil }},
		{"a previous incarnation of the same name", "own-squat-incarnation", func(m *memberv1alpha1.Member) []metav1.OwnerReference {
			return []metav1.OwnerReference{{
				APIVersion: memberv1alpha1.GroupVersion.String(), Kind: memberKind, Name: m.Name,
				UID: "uid-previous-incarnation", Controller: new(true),
			}}
		}},
		{"another controller kind", "own-squat-kind", func(m *memberv1alpha1.Member) []metav1.OwnerReference {
			return []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: "ReplicaSet", Name: m.Name, UID: "uid-replicaset", Controller: new(true),
			}}
		}},
	}

	It("creates its pod with the Member as controller and credits it", func() {
		m := newNodePortMember("own-render", true)
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { cleanup(m) })

		reconcileOnce(m)
		live := getMember(m)
		ref := metav1.GetControllerOf(getPod(m))
		Expect(ref).NotTo(BeNil(), "the reconciler stamps a controller reference")
		Expect(ref.APIVersion).To(Equal(memberv1alpha1.GroupVersion.String()))
		Expect(ref.Kind).To(Equal(memberKind))
		Expect(ref.Name).To(Equal(m.Name))
		Expect(ref.UID).To(Equal(live.UID))
		Expect(podControlledBy(getPod(m), live)).To(BeTrue())

		By("the owned render progresses: a second pass credits it and creates nothing")
		podUID := getPod(m).UID
		reconcileOnce(m)
		Expect(getPod(m).UID).To(Equal(podUID))
		Expect(getMember(m).Status.PodName).To(Equal(m.Spec.MemberName))
		Expect(podRunning(m).Reason).NotTo(Equal(reasonPodOwnershipUnknown))
	})

	It("never credits, adopts, replaces or deletes a same-name pod it does not control, then recovers once the name is free", func() {
		for _, tc := range foreignCases {
			name := tc.name
			By("a pod held by " + name)
			m := newNodePortMember(tc.member, true)
			Expect(k8sClient.Create(ctx, m)).To(Succeed())
			DeferCleanup(func() { cleanup(m) })
			foreign := squat(m, tc.owners(m))

			res := reconcileOnce(m)
			Expect(res.RequeueAfter).To(BeNumerically(">", 0), "a pod it does not own never triggers its reconcile: it polls")
			pod := getPod(m)
			Expect(pod.UID).To(Equal(foreign.UID), "the foreign pod is neither deleted nor replaced (%s)", name)
			Expect(pod.OwnerReferences).To(Equal(foreign.OwnerReferences), "and never adopted (%s)", name)
			Expect(pod.DeletionTimestamp.IsZero()).To(BeTrue())
			st := getMember(m).Status
			Expect(st.PodName).To(BeEmpty(), "nothing of the foreign pod is credited (%s)", name)
			Expect(st.PodUID).To(BeEmpty())
			Expect(st.Image).To(BeEmpty())
			Expect(st.AppliedConfigHash).To(BeEmpty())
			c := podRunning(m)
			Expect(c).NotTo(BeNil())
			Expect(c.Status).To(Equal(metav1.ConditionFalse))
			Expect(c.Reason).To(Equal(reasonPodOwnershipUnknown))
			Expect(drainEvents(recorder)).To(ContainElement(ContainSubstring(reasonPodOwnershipUnknown)))

			By("the name is freed: the Member creates and credits its own pod")
			Expect(k8sClient.Delete(ctx, pod, crclient.GracePeriodSeconds(0))).To(Succeed())
			reconcileOnce(m)
			own := getPod(m)
			Expect(own.UID).NotTo(Equal(foreign.UID))
			Expect(podControlledBy(own, getMember(m))).To(BeTrue())
			reconcileOnce(m)
			Expect(getMember(m).Status.PodName).To(Equal(m.Spec.MemberName))
			Expect(podRunning(m).Reason).NotTo(Equal(reasonPodOwnershipUnknown))
		}
	})

	It("never deletes a same-name pod it does not control during finalization, and releases once the name is free", func() {
		m := newNodePortMember("own-finalize", true)
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { cleanup(m) })
		foreign := squat(m, nil)
		reconcileOnce(m) // adds the finalizer; reports the unknown ownership
		Expect(getMember(m).Finalizers).To(ContainElement(dataCleanupFinalizer))

		Expect(k8sClient.Delete(ctx, getMember(m))).To(Succeed())
		res := reconcileOnce(m)
		Expect(res.RequeueAfter).To(BeNumerically(">", 0))
		Expect(getPod(m).UID).To(Equal(foreign.UID), "the finalizer never deletes a pod this Member does not control")
		Expect(getPod(m).DeletionTimestamp.IsZero()).To(BeTrue())
		Expect(getMember(m).Finalizers).To(ContainElement(dataCleanupFinalizer),
			"the data's fate is not decided while a pod of unknown ownership holds the name")
		Expect(drainEvents(recorder)).To(ContainElement(ContainSubstring("Deletion of Member")))

		By("the name is freed: the finalizer completes")
		Expect(k8sClient.Delete(ctx, getPod(m), crclient.GracePeriodSeconds(0))).To(Succeed())
		reconcileOnce(m)
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, keyOf(m), &memberv1alpha1.Member{}))).To(BeTrue(),
			"the Member is released once no foreign pod holds its name")
	})

	It("reads controller ownership by group, kind, name and UID", func() {
		m := fixtureMember("new")
		pod := &corev1.Pod{}
		Expect(podControlledBy(pod, m)).To(BeFalse(), "unowned")
		good := metav1.OwnerReference{
			APIVersion: memberv1alpha1.GroupVersion.String(), Kind: memberKind,
			Name: m.Name, UID: m.UID, Controller: new(true),
		}
		pod.OwnerReferences = []metav1.OwnerReference{good}
		Expect(podControlledBy(pod, m)).To(BeTrue())
		for _, mutate := range []func(*metav1.OwnerReference){
			func(r *metav1.OwnerReference) { r.Controller = nil },
			func(r *metav1.OwnerReference) { r.UID = "other" },
			func(r *metav1.OwnerReference) { r.Name = "other" },
			func(r *metav1.OwnerReference) { r.Kind = "Pod" },
			func(r *metav1.OwnerReference) { r.APIVersion = "apps/v1" },
			func(r *metav1.OwnerReference) { r.APIVersion = "not/a/version" },
		} {
			ref := good
			mutate(&ref)
			pod.OwnerReferences = []metav1.OwnerReference{ref}
			Expect(podControlledBy(pod, m)).To(BeFalse(), "%+v", ref)
		}
	})
})

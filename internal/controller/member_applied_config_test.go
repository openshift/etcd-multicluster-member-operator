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
	schedulingv1 "k8s.io/api/scheduling/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	crclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-member-operator/pkg/effectiveconfig"
)

// The observed applied-configuration identity (#15 RM): status carries
// the canonical identity of the effective workload configuration only
// for the current, correctly rendered, running and ready pod — never
// merely from spec — and clears it on drift, deletion and recreation.
// The control operator's roll gate requires exactly this proof before it
// advances a tuned quorum, so a member operator that renders nothing, a
// pod from an older template, or a stale observation must all fail that
// gate closed.
var _ = Describe("Observed applied configuration identity (#15)", func() {
	ctx := context.Background()

	// The baseline effective configuration names the member-plane priority
	// class, which the member manifests install on a real plane; envtest
	// needs the object itself or the API server refuses the pod outright.
	BeforeEach(func() {
		preemptNever := corev1.PreemptNever
		class := &schedulingv1.PriorityClass{
			ObjectMeta:       metav1.ObjectMeta{Name: effectiveconfig.DefaultMemberPriorityClassName},
			Value:            100,
			PreemptionPolicy: &preemptNever,
		}
		err := k8sClient.Create(ctx, class)
		if err != nil {
			Expect(errors.IsAlreadyExists(err)).To(BeTrue(), "creating the priority class: %v", err)
		}
	})

	reconcileOnce := func(m *memberv1alpha1.Member) {
		r := &MemberReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(),
			APIReader: k8sClient,
		}
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: keyOf(m)})
		Expect(err).NotTo(HaveOccurred())
	}
	getMember := func(m *memberv1alpha1.Member) *memberv1alpha1.Member {
		var live memberv1alpha1.Member
		Expect(k8sClient.Get(ctx, keyOf(m), &live)).To(Succeed())
		return &live
	}
	getPod := func(m *memberv1alpha1.Member) *corev1.Pod {
		var pod corev1.Pod
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: m.Namespace, Name: m.Spec.MemberName}, &pod)).To(Succeed())
		return &pod
	}
	// setPodStatus stands in for the kubelet: it reports the pod running
	// and, when ready is true, its readiness probe (etcdctl endpoint
	// health against the advertised NodePort) having passed — which is
	// what proves etcd is actually serving the rendered args.
	setPodStatus := func(m *memberv1alpha1.Member, ready bool) {
		pod := getPod(m)
		pod.Status.Phase = corev1.PodRunning
		readyCond := corev1.ConditionFalse
		if ready {
			readyCond = corev1.ConditionTrue
		}
		pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: readyCond}}
		Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())
	}
	// configuredMember builds an adopted member opted into the baseline.
	configuredMember := func(name string) *memberv1alpha1.Member {
		m := newNodePortMember(name, true)
		m.Spec.EffectiveConfig = &memberv1alpha1.MemberEffectiveConfig{}
		return m
	}
	cleanup := func(m *memberv1alpha1.Member) {
		_ = k8sClient.Delete(ctx, m)
		_ = k8sClient.Delete(ctx, getPod(m))
		svc := &corev1.Service{}
		_ = k8sClient.Get(ctx, types.NamespacedName{Namespace: m.Namespace, Name: m.Spec.MemberName}, svc)
		_ = k8sClient.Delete(ctx, svc)
	}
	// baselineIdentity is the canonical identity of the empty effective
	// configuration: the same fingerprint the control operator computes
	// from its target through the vendored package.
	baselineIdentity := effectiveconfig.Resolve(&memberv1alpha1.MemberEffectiveConfig{}).Identity()

	It("earns the identity only once the rendered pod is running and ready", func() {
		m := configuredMember("applied-converge")
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { cleanup(m) })

		By("creating the pod: nothing is proven yet")
		reconcileOnce(m)
		pod := getPod(m)
		status := getMember(m).Status
		Expect(status.AppliedConfigHash).To(BeEmpty(), "a pod that has not started proves nothing")
		Expect(status.PodUID).To(Equal(string(pod.UID)), "the observation names the pod it came from")

		By("running the pod without readiness: the gate holds etcd or the probe fails; still nothing")
		setPodStatus(m, false)
		reconcileOnce(m)
		Expect(getMember(m).Status.AppliedConfigHash).To(BeEmpty())

		By("the pod running and ready: the identity is reported")
		setPodStatus(m, true)
		reconcileOnce(m)
		status = getMember(m).Status
		Expect(status.AppliedConfigHash).To(Equal(baselineIdentity))
		Expect(status.PodUID).To(Equal(string(getPod(m).UID)))

		By("holding steady: a second pass writes nothing new")
		reconcileOnce(m)
		Expect(getMember(m).Status.AppliedConfigHash).To(Equal(baselineIdentity))
	})

	It("clears the identity when the pod drifts from the rendered template", func() {
		m := configuredMember("applied-drift")
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { cleanup(m) })

		reconcileOnce(m)
		setPodStatus(m, true)
		reconcileOnce(m)
		Expect(getMember(m).Status.AppliedConfigHash).To(Equal(baselineIdentity))

		By("rolling the image: the live pod's stored render hash no longer matches, as a pod left by an older render generation would not")
		live := getMember(m)
		live.Spec.Image = fixtureDriftImage
		Expect(k8sClient.Update(ctx, live)).To(Succeed())
		reconcileOnce(m)

		status := getMember(m).Status
		Expect(status.AppliedConfigHash).To(BeEmpty(),
			"a pod rendered by another template no longer proves the configuration, even though it still runs")
		Expect(staleConditionOf(getMember(m))).NotTo(BeNil())

		By("reverting the image: rendered matches live again, the identity is re-earned")
		live = getMember(m)
		live.Spec.Image = fixtureImage
		Expect(k8sClient.Update(ctx, live)).To(Succeed())
		reconcileOnce(m)
		Expect(getMember(m).Status.AppliedConfigHash).To(Equal(baselineIdentity))
	})

	It("withholds the identity from a tampered pod whose stored hash still matches", func() {
		// Belt and braces: the annotation records the render generation
		// the pod was CREATED from; the API server permits later changes
		// of a standing container's image, and a pod changed that way
		// keeps its matching annotation. The structural live-vs-render
		// check must still refuse to certify what the pod actually runs.
		m := configuredMember("applied-tamper")
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { cleanup(m) })

		reconcileOnce(m)
		setPodStatus(m, true)
		reconcileOnce(m)
		Expect(getMember(m).Status.AppliedConfigHash).To(Equal(baselineIdentity))

		By("changing the live etcd image without touching the stored hash")
		pod := getPod(m)
		pod.Spec.Containers[0].Image = fixtureDriftImage
		Expect(k8sClient.Update(ctx, pod)).To(Succeed())
		reconcileOnce(m)

		Expect(getMember(m).Status.AppliedConfigHash).To(BeEmpty(),
			"a pod running a different image than the render must not be certified, whatever its annotation says")
		Expect(staleConditionOf(getMember(m))).To(BeNil(),
			"the stored hash still matches, so the #48 drift condition is not this gate's business")

		By("reverting the tamper: the identity is re-earned")
		pod = getPod(m)
		pod.Spec.Containers[0].Image = fixtureImage
		Expect(k8sClient.Update(ctx, pod)).To(Succeed())
		reconcileOnce(m)
		Expect(getMember(m).Status.AppliedConfigHash).To(Equal(baselineIdentity))
	})

	It("clears the identity across a pod recreation and re-earns it under the new UID", func() {
		m := configuredMember("applied-recreate")
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { cleanup(m) })

		reconcileOnce(m)
		setPodStatus(m, true)
		reconcileOnce(m)
		Expect(getMember(m).Status.AppliedConfigHash).To(Equal(baselineIdentity))

		By("the control operator's drift roll deletes the pod")
		pod := getPod(m)
		Expect(k8sClient.Delete(ctx, pod, crclient.GracePeriodSeconds(0))).To(Succeed())
		reconcileOnce(m)

		newPod := getPod(m)
		status := getMember(m).Status
		Expect(newPod.UID).NotTo(Equal(pod.UID))
		Expect(status.AppliedConfigHash).To(BeEmpty(),
			"a freshly recreated pod has not proven anything yet")
		Expect(status.PodUID).To(Equal(string(newPod.UID)),
			"the observation must never name the deleted pod")

		By("the successor becomes ready: the identity returns with the new pod's UID")
		setPodStatus(m, true)
		reconcileOnce(m)
		status = getMember(m).Status
		Expect(status.AppliedConfigHash).To(Equal(baselineIdentity))
		Expect(status.PodUID).To(Equal(string(newPod.UID)))
	})

	It("never reports an identity for a legacy member, but still names its pod", func() {
		// Nil-safe legacy: a Member without an effective configuration
		// reports no identity — there is no configuration to observe —
		// and an older member operator that renders none fails the
		// control operator's tuned gate exactly the same way.
		m := newNodePortMember("applied-legacy", true)
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { cleanup(m) })

		reconcileOnce(m)
		setPodStatus(m, true)
		reconcileOnce(m)

		status := getMember(m).Status
		Expect(status.AppliedConfigHash).To(BeEmpty())
		Expect(status.PodUID).To(Equal(string(getPod(m).UID)))
	})

	It("round-trips the new observations through statusEqual", func() {
		set := memberv1alpha1.MemberStatus{
			PodUID:            "uid-1",
			AppliedConfigHash: baselineIdentity,
		}
		same := memberv1alpha1.MemberStatus{
			PodUID:            "uid-1",
			AppliedConfigHash: baselineIdentity,
		}
		Expect(statusEqual(set, same)).To(BeTrue())
		for name, mutate := range map[string]func(*memberv1alpha1.MemberStatus){
			"podUID":            func(s *memberv1alpha1.MemberStatus) { s.PodUID = "uid-2" },
			"appliedConfigHash": func(s *memberv1alpha1.MemberStatus) { s.AppliedConfigHash = "" },
		} {
			changed := same
			mutate(&changed)
			Expect(statusEqual(set, changed)).To(BeFalse(), "%s must persist, not be skipped", name)
		}
	})
})

// staleConditionOf returns the member's PodTemplateStale condition, or nil.
func staleConditionOf(m *memberv1alpha1.Member) *metav1.Condition {
	for i := range m.Status.Conditions {
		if m.Status.Conditions[i].Type == conditionPodTemplateStale {
			return &m.Status.Conditions[i]
		}
	}
	return nil
}

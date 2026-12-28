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
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	crclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	corev1 "k8s.io/api/core/v1"

	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

var _ = Describe("Member Controller", func() {
	Context("When reconciling a resource", func() {
		const (
			resourceName      = "test-resource"
			resourceNamespace = "default"
		)

		ctx := context.Background()

		typeNamespacedName := types.NamespacedName{
			Name:      resourceName,
			Namespace: resourceNamespace,
		}
		member := &memberv1alpha1.Member{}

		BeforeEach(func() {
			By("creating the custom resource for the Kind Member")
			err := k8sClient.Get(ctx, typeNamespacedName, member)
			if err != nil && errors.IsNotFound(err) {
				resource := &memberv1alpha1.Member{
					ObjectMeta: metav1.ObjectMeta{
						Name:      resourceName,
						Namespace: resourceNamespace,
					},
					Spec: memberv1alpha1.MemberSpec{
						QuorumName:          fixtureQuorum,
						MemberName:          resourceName,
						Image:               fixtureImage,
						Advertisement:       memberv1alpha1.MemberAdvertisement{NodeName: "node-1", Address: "10.0.0.1"},
						InitialClusterToken: fixtureQuorum,
						InitialCluster: []memberv1alpha1.MemberPeer{
							{Name: resourceName, PeerURL: "https://10.0.0.1:12380"},
						},
						TLS: memberv1alpha1.MemberTLS{
							CASecretName:   "cluster1-ca",
							CertSecretName: resourceName + "-tls",
						},
					},
				}
				Expect(k8sClient.Create(ctx, resource)).To(Succeed())
			}
		})

		AfterEach(func() {
			resource := &memberv1alpha1.Member{}
			err := k8sClient.Get(ctx, typeNamespacedName, resource)
			Expect(err).NotTo(HaveOccurred())

			By("Cleanup the specific resource instance Member")
			Expect(k8sClient.Delete(ctx, resource)).To(Succeed())
		})
		It("should successfully reconcile the resource", func() {
			By("Reconciling the created resource")
			controllerReconciler := &MemberReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
			}

			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())
			// This scaffold test asserts only that Reconcile returns without error.
			// Behaviour is covered by the superproject end-to-end harness.
		})
	})
})

// stampVersionOutput is the etcd-version init container's termination
// message as the real V3 operand writes it (see pkg/etcdbinary's
// fixtures, captured from the pinned digest).
const stampVersionOutput = "etcd Version: 3.6.16\n" +
	"Git SHA: 0066318fa\n" +
	"Go Version: go1.26.10 (Red Hat 1.26.10-1.el9_8) X:strictfipsruntime\n" +
	"Go OS/Arch: linux/amd64\n"

var _ = Describe("Member pod-start version stamp (#44)", func() {
	ctx := context.Background()

	var recorder *record.FakeRecorder

	reconcileOnce := func(m *memberv1alpha1.Member) {
		r := &MemberReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(),
			APIReader: k8sClient,
			Recorder:  recorder,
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
	// setInitStatus stands in for the kubelet: it reports the etcd-version
	// init container's state, which envtest does not run.
	setInitStatus := func(m *memberv1alpha1.Member, state corev1.ContainerState) {
		pod := getPod(m)
		pod.Status.InitContainerStatuses = []corev1.ContainerStatus{{Name: etcdVersionContainer, State: state}}
		Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())
	}
	terminated := func(exitCode int32, message string) corev1.ContainerState {
		return corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: exitCode, Message: message}}
	}
	cleanup := func(m *memberv1alpha1.Member) {
		_ = k8sClient.Delete(ctx, m)
		_ = k8sClient.Delete(ctx, getPod(m))
		var svc corev1.Service
		_ = k8sClient.Get(ctx, types.NamespacedName{Namespace: m.Namespace, Name: m.Spec.MemberName}, &svc)
		_ = k8sClient.Delete(ctx, &svc)
	}

	// drainEvents returns everything the fake recorder has buffered.
	drainEvents := func() []string {
		var events []string
		for {
			select {
			case e := <-recorder.Events:
				events = append(events, e)
			default:
				return events
			}
		}
	}

	BeforeEach(func() { recorder = record.NewFakeRecorder(16) })

	It("stamps the version when the init container exits 0", func() {
		m := newNodePortMember("stamp-ok", true)
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { cleanup(m) })

		reconcileOnce(m)
		Expect(getMember(m).Status.EtcdVersion).To(BeEmpty(), "not measured before the init container finishes")

		setInitStatus(m, terminated(0, stampVersionOutput))
		reconcileOnce(m)
		Expect(getMember(m).Status.EtcdVersion).To(Equal("3.6.16"))
	})

	It("leaves the stamp empty while the init container is still running", func() {
		m := newNodePortMember("stamp-running", true)
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { cleanup(m) })

		reconcileOnce(m)
		setInitStatus(m, corev1.ContainerState{Running: &corev1.ContainerStateRunning{}})
		reconcileOnce(m)
		Expect(getMember(m).Status.EtcdVersion).To(BeEmpty())
	})

	It("leaves the stamp empty when the init container failed", func() {
		// The fail-closed shape: a failed etcd-version init container keeps
		// the member from starting; the version is not guessed.
		m := newNodePortMember("stamp-failed", true)
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { cleanup(m) })

		reconcileOnce(m)
		setInitStatus(m, terminated(1, ""))
		reconcileOnce(m)
		Expect(getMember(m).Status.EtcdVersion).To(BeEmpty())
	})

	It("leaves the stamp empty and records an event on unparseable output", func() {
		m := newNodePortMember("stamp-garbage", true)
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { cleanup(m) })

		reconcileOnce(m)
		setInitStatus(m, terminated(0, "not an etcd binary"))
		reconcileOnce(m)
		Expect(getMember(m).Status.EtcdVersion).To(BeEmpty(), "unknown, never guessed")
		Expect(drainEvents()).To(ContainElement(ContainSubstring("EtcdVersionUnreadable")))
	})

	It("does not carry the stamp across pod absence, like podIP", func() {
		m := newNodePortMember("stamp-lifecycle", true)
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { cleanup(m) })

		reconcileOnce(m)
		setInitStatus(m, terminated(0, stampVersionOutput))
		reconcileOnce(m)
		Expect(getMember(m).Status.EtcdVersion).To(Equal("3.6.16"))

		By("recreating the pod without its init container having run")
		pod := getPod(m)
		Expect(k8sClient.Delete(ctx, pod, crclient.GracePeriodSeconds(0))).To(Succeed())
		reconcileOnce(m)
		Expect(getPod(m).UID).NotTo(Equal(pod.UID), "a missing pod is recreated from the current template")
		Expect(getMember(m).Status.EtcdVersion).To(BeEmpty(),
			"the stamp certifies one pod's binary; a new pod is unmeasured until its init container runs")
	})

	It("round-trips the stamp through statusEqual", func() {
		a := memberv1alpha1.MemberStatus{EtcdVersion: "3.6.16"}
		b := memberv1alpha1.MemberStatus{EtcdVersion: "3.6.16"}
		Expect(statusEqual(a, b)).To(BeTrue())
		b.EtcdVersion = ""
		Expect(statusEqual(a, b)).To(BeFalse(), "an unset stamp must persist, not be skipped")
	})
})

var _ = Describe("Member template drift reporting (#48)", func() {
	ctx := context.Background()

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
	staleCondition := func(m *memberv1alpha1.Member) *metav1.Condition {
		return meta.FindStatusCondition(getMember(m).Status.Conditions, conditionPodTemplateStale)
	}
	cleanup := func(m *memberv1alpha1.Member) {
		_ = k8sClient.Delete(ctx, m)
		_ = k8sClient.Delete(ctx, getPod(m))
		var svc corev1.Service
		_ = k8sClient.Get(ctx, types.NamespacedName{Namespace: m.Namespace, Name: m.Spec.MemberName}, &svc)
		_ = k8sClient.Delete(ctx, &svc)
	}

	It("reports etcd-container drift without touching the pod", func() {
		m := newNodePortMember("drift-image", true)
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { cleanup(m) })

		reconcileOnce(m)
		podUID := getPod(m).UID
		Expect(staleCondition(m)).To(BeNil())

		By("rolling the image: the rendered template changes under a live pod")
		live := getMember(m)
		live.Spec.Image = fixtureDriftImage
		Expect(k8sClient.Update(ctx, live)).To(Succeed())
		reconcileOnce(m)

		pod := getPod(m)
		Expect(pod.UID).To(Equal(podUID), "a drifted pod keeps serving until the coordinated drift roll deletes it")
		Expect(pod.DeletionTimestamp.IsZero()).To(BeTrue())
		cond := staleCondition(m)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionTrue))
		Expect(cond.Reason).To(Equal("EtcdContainerChanged"), "the reason names the drifted area")

		By("reverting the image: rendered matches live again, the condition clears")
		live = getMember(m)
		live.Spec.Image = fixtureImage
		Expect(k8sClient.Update(ctx, live)).To(Succeed())
		reconcileOnce(m)
		Expect(staleCondition(m)).To(BeNil())
		Expect(getPod(m).UID).To(Equal(podUID))
	})

	It("treats an init-container-only difference as no drift at all", func() {
		// The #48 shape at reconcile level: a live pod whose spec differs
		// from the rendered template only in its init containers is NOT
		// drift — no restart, no condition. The pod is created directly
		// with an init container the template does not render, carrying
		// the hash of its own spec.
		m := newNodePortMember("drift-init", true)
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { cleanup(m) })

		reconcileOnce(m) // creates the Service and the first pod
		clientNP := getMember(m).Status.ClientNodePort
		Expect(k8sClient.Delete(ctx, getPod(m), crclient.GracePeriodSeconds(0))).To(Succeed())

		pod := memberPod(m, true, clientNP, "").DeepCopy()
		pod.Spec.InitContainers = append(pod.Spec.InitContainers,
			corev1.Container{Name: "some-future-orchestration", Image: "img"})
		pod.Annotations[podHashAnnotation] = podTemplateHash(pod)
		// The reconciler's own create path always stamps the Member as the
		// pod's controller (#15): only a pod it controls is credited.
		Expect(controllerutil.SetControllerReference(getMember(m), pod, k8sClient.Scheme())).To(Succeed())
		Expect(k8sClient.Create(ctx, pod)).To(Succeed())

		reconcileOnce(m)
		Expect(getPod(m).UID).To(Equal(pod.UID), "init-only churn restarts nothing")
		Expect(staleCondition(m)).To(BeNil(), "and reports nothing")
	})

	It("recreates a missing pod from the current template", func() {
		m := newNodePortMember("drift-missing", true)
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { cleanup(m) })

		reconcileOnce(m)
		pod := getPod(m)
		podUID := pod.UID

		By("the control operator's drift roll deletes the drifted pod")
		Expect(k8sClient.Delete(ctx, pod, crclient.GracePeriodSeconds(0))).To(Succeed())
		reconcileOnce(m)

		newPod := getPod(m)
		Expect(newPod.UID).NotTo(Equal(podUID), "the recreation is how a coordinated restart lands")
		Expect(newPod.Annotations[podHashAnnotation]).To(Equal(podTemplateHash(memberPod(m, true, getMember(m).Status.ClientNodePort, ""))))
	})
})

var _ = Describe("Member pause annotation (#21)", func() {
	ctx := context.Background()

	var recorder *record.FakeRecorder

	reconcileOnce := func(m *memberv1alpha1.Member) {
		r := &MemberReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(),
			APIReader: k8sClient,
			Recorder:  recorder,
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
	podMissing := func(m *memberv1alpha1.Member) bool {
		var pod corev1.Pod
		err := k8sClient.Get(ctx, types.NamespacedName{Namespace: m.Namespace, Name: m.Spec.MemberName}, &pod)
		if errors.IsNotFound(err) {
			return true
		}
		Expect(err).NotTo(HaveOccurred())
		return false
	}
	pause := func(m *memberv1alpha1.Member) {
		live := getMember(m)
		if live.Annotations == nil {
			live.Annotations = map[string]string{}
		}
		live.Annotations[memberv1alpha1.AnnotationPaused] = "true"
		Expect(k8sClient.Update(ctx, live)).To(Succeed())
	}
	unpause := func(m *memberv1alpha1.Member) {
		live := getMember(m)
		delete(live.Annotations, memberv1alpha1.AnnotationPaused)
		if len(live.Annotations) == 0 {
			live.Annotations = nil
		}
		Expect(k8sClient.Update(ctx, live)).To(Succeed())
	}
	pausedCondition := func(m *memberv1alpha1.Member) *metav1.Condition {
		return meta.FindStatusCondition(getMember(m).Status.Conditions, memberv1alpha1.ConditionPaused)
	}
	cleanup := func(m *memberv1alpha1.Member) {
		_ = k8sClient.Delete(ctx, m)
		if !podMissing(m) {
			_ = k8sClient.Delete(ctx, getPod(m))
		}
		svc := &corev1.Service{}
		_ = k8sClient.Get(ctx, types.NamespacedName{Namespace: m.Namespace, Name: m.Spec.MemberName}, svc)
		_ = k8sClient.Delete(ctx, svc)
	}

	BeforeEach(func() { recorder = record.NewFakeRecorder(64) })

	It("does not recreate a deleted pod while paused and persists the Paused condition", func() {
		m := newNodePortMember("pause-hold", true)
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { cleanup(m) })

		reconcileOnce(m)
		before := getMember(m).Status
		running := meta.FindStatusCondition(before.Conditions, conditionPodRunning)
		Expect(running).NotTo(BeNil())

		By("pausing the member and deleting its pod")
		pause(m)
		drainEvents(recorder) // drop pre-pause events
		Expect(k8sClient.Delete(ctx, getPod(m), crclient.GracePeriodSeconds(0))).To(Succeed())
		reconcileOnce(m)

		Expect(podMissing(m)).To(BeTrue(), "a paused member must not recreate its pod")
		cond := pausedCondition(m)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionTrue))
		Expect(cond.Reason).To(Equal("Paused"))
		Expect(drainEvents(recorder)).To(ContainElement(ContainSubstring("ReconcilePaused")))

		By("keeping the pre-pause status and children otherwise intact")
		live := getMember(m)
		kept := meta.FindStatusCondition(live.Status.Conditions, conditionPodRunning)
		Expect(kept).NotTo(BeNil())
		Expect(kept.Status).To(Equal(running.Status))
		Expect(kept.Reason).To(Equal(running.Reason))
		Expect(live.Status.NodeName).To(Equal(before.NodeName))
		Expect(live.Status.ClientNodePort).To(Equal(before.ClientNodePort))
		svc := &corev1.Service{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{
			Namespace: m.Namespace, Name: m.Spec.MemberName}, svc)).To(Succeed(),
			"the pause must not remove the member Service")

		By("holding steady: a second paused pass writes and emits nothing")
		reconcileOnce(m)
		Expect(drainEvents(recorder)).To(BeEmpty())
	})

	It("recreates the pod and clears the Paused condition when unpaused", func() {
		m := newNodePortMember("pause-resume", true)
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { cleanup(m) })

		reconcileOnce(m)
		pause(m)
		Expect(k8sClient.Delete(ctx, getPod(m), crclient.GracePeriodSeconds(0))).To(Succeed())
		reconcileOnce(m)
		Expect(podMissing(m)).To(BeTrue())
		Expect(pausedCondition(m)).NotTo(BeNil(), "paused before the unpause")

		By("removing the annotation: reconciliation resumes")
		unpause(m)
		reconcileOnce(m)

		Expect(podMissing(m)).To(BeFalse(), "an unpaused member recreates its pod")
		Expect(pausedCondition(m)).To(BeNil(), "the Paused condition must clear on the unpause")
		Expect(meta.FindStatusCondition(getMember(m).Status.Conditions, conditionPodRunning)).NotTo(BeNil(),
			"the resumed reconcile reports the pod as usual")
	})

	It("still deletes cleanly while paused", func() {
		m := newNodePortMember("pause-delete", true)
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		reconcileOnce(m)
		Expect(getMember(m).Finalizers).To(ContainElement(dataCleanupFinalizer))
		pause(m)

		By("deleting the paused member")
		Expect(k8sClient.Delete(ctx, m)).To(Succeed())
		r := &MemberReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(),
			APIReader: k8sClient,
			Recorder:  recorder,
		}
		deadline := time.Now().Add(20 * time.Second)
		for {
			_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: keyOf(m)})
			Expect(err).NotTo(HaveOccurred())
			if errors.IsNotFound(k8sClient.Get(ctx, keyOf(m), &memberv1alpha1.Member{})) {
				break
			}
			if time.Now().After(deadline) {
				Fail("a paused Member must not wedge deletion")
			}
			time.Sleep(100 * time.Millisecond)
		}

		Expect(podMissing(m)).To(BeTrue(), "the finalizer removes the pod even while paused")
		svc := &corev1.Service{}
		Expect(errors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{
			Namespace: m.Namespace, Name: m.Spec.MemberName}, svc))).To(BeTrue(),
			"the member Service goes with the pod")
	})

	It("round-trips the Paused condition through statusEqual", func() {
		unset := memberv1alpha1.MemberStatus{}
		set := memberv1alpha1.MemberStatus{Conditions: []metav1.Condition{{
			Type: memberv1alpha1.ConditionPaused, Status: metav1.ConditionTrue, Reason: "Paused",
		}}}
		Expect(statusEqual(unset, set)).To(BeFalse(), "setting Paused must persist, not be skipped")
		Expect(statusEqual(set, unset)).To(BeFalse(), "clearing a set Paused must persist, not be skipped")
		Expect(statusEqual(set, set)).To(BeTrue())
	})
})

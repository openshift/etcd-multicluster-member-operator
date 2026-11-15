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
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	crclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	corev1 "k8s.io/api/core/v1"

	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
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
			APIReader: k8sClient, CleanupNamespace: testNamespace,
			Recorder: recorder,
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
			APIReader: k8sClient, CleanupNamespace: testNamespace,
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
		live.Spec.Image = "quay.io/openshift/origin-etcd@sha256:330bdb7c6abfc7d9a06bf1f198ccffa7cb54e809f5b4fe095c7e66c66502e915"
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

		pod := memberPod(m, true, clientNP).DeepCopy()
		pod.Spec.InitContainers = append(pod.Spec.InitContainers,
			corev1.Container{Name: "some-future-orchestration", Image: "img"})
		pod.Annotations[podHashAnnotation] = podTemplateHash(pod)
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
		Expect(newPod.Annotations[podHashAnnotation]).To(Equal(podTemplateHash(memberPod(m, true, getMember(m).Status.ClientNodePort))))
	})
})

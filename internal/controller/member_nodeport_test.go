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
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
)

// newNodePortMember builds a valid Member for the Service/pod envtest cases.
func newNodePortMember(name string, withInitialCluster bool) *memberv1alpha1.Member {
	initial := []memberv1alpha1.MemberPeer{{Name: name, PeerURL: "https://10.89.0.4:31876"}}
	if !withInitialCluster {
		initial = nil
	}
	return &memberv1alpha1.Member{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: memberv1alpha1.MemberSpec{
			QuorumName:          "np",
			MemberName:          name,
			Image:               "quay.io/openshift/origin-etcd@sha256:b525b63b604620a2b6c851917f220c12d3dfe46f35fe8d98ed86e89d2abbf8e5",
			NodeName:            "np-node",
			AdvertisedAddress:   "10.89.0.4",
			InitialClusterToken: "np",
			InitialClusterState: "new",
			InitialCluster:      initial,
			TLS:                 memberv1alpha1.MemberTLS{CASecretName: "np-ca", CertSecretName: name + "-tls"},
		},
	}
}

func serviceNodePortsOf(svc *corev1.Service) (int32, int32) {
	var client, peer int32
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

var _ = Describe("Member NodePort Services", func() {
	ctx := context.Background()

	rec := func() *MemberReconciler {
		return &MemberReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(),
			APIReader: k8sClient, CleanupNamespace: "default",
		}
	}
	reconcileOnce := func(m *memberv1alpha1.Member) reconcile.Result {
		res, err := rec().Reconcile(ctx, reconcile.Request{NamespacedName: keyOf(m)})
		Expect(err).NotTo(HaveOccurred())
		return res
	}
	getMember := func(m *memberv1alpha1.Member) *memberv1alpha1.Member {
		var live memberv1alpha1.Member
		Expect(k8sClient.Get(ctx, keyOf(m), &live)).To(Succeed())
		return &live
	}
	getService := func(m *memberv1alpha1.Member) (*corev1.Service, error) {
		var svc corev1.Service
		err := k8sClient.Get(ctx, types.NamespacedName{Namespace: m.Namespace, Name: m.Spec.MemberName}, &svc)
		return &svc, err
	}
	getPod := func(m *memberv1alpha1.Member) (*corev1.Pod, error) {
		var pod corev1.Pod
		err := k8sClient.Get(ctx, types.NamespacedName{Namespace: m.Namespace, Name: m.Spec.MemberName}, &pod)
		return &pod, err
	}
	cleanup := func(m *memberv1alpha1.Member) {
		_ = k8sClient.Delete(ctx, m)
		svc, _ := getService(m)
		_ = k8sClient.Delete(ctx, svc)
		pod, _ := getPod(m)
		_ = k8sClient.Delete(ctx, pod)
	}

	It("creates the Service, publishes its NodePorts, and advertises them from the pod", func() {
		m := newNodePortMember("np-start", true)
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { cleanup(m) })

		reconcileOnce(m)

		svc, err := getService(m)
		Expect(err).NotTo(HaveOccurred(), "the Service must exist before the pod")
		clientNP, peerNP := serviceNodePortsOf(svc)
		Expect(clientNP).NotTo(BeZero(), "the API server assigns nodePort synchronously")
		Expect(peerNP).NotTo(BeZero())

		live := getMember(m)
		Expect(live.Status.ClientNodePort).To(Equal(clientNP))
		Expect(live.Status.PeerNodePort).To(Equal(peerNP))

		pod, err := getPod(m)
		Expect(err).NotTo(HaveOccurred())
		Expect(pod.Spec.HostNetwork).To(BeFalse())
		Expect(podArg(pod, "--advertise-client-urls")).To(Equal(fmt.Sprintf("https://10.89.0.4:%d", clientNP)))
		Expect(podArg(pod, "--initial-advertise-peer-urls")).To(Equal(fmt.Sprintf("https://10.89.0.4:%d", peerNP)))
	})

	It("withholds the pod until the bootstrap configuration is projected", func() {
		m := newNodePortMember("np-gate", false)
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { cleanup(m) })

		res := reconcileOnce(m)
		Expect(res.RequeueAfter).To(BeNumerically(">", 0))
		svc, err := getService(m)
		Expect(err).NotTo(HaveOccurred(), "the Service is still created while the pod waits")
		clientNP, _ := serviceNodePortsOf(svc)
		Expect(clientNP).NotTo(BeZero())

		By("not starting a pod without initialCluster")
		_, err = getPod(m)
		Expect(err).To(HaveOccurred())
		live := getMember(m)
		Expect(live.Status.ClientNodePort).To(Equal(clientNP))
		cond := meta.FindStatusCondition(live.Status.Conditions, "PodRunning")
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal("AwaitingInitialCluster"))

		By("starting the pod once initialCluster arrives")
		live.Spec.InitialCluster = []memberv1alpha1.MemberPeer{
			{Name: m.Name, PeerURL: fmt.Sprintf("https://10.89.0.4:%d", live.Status.PeerNodePort)},
		}
		Expect(k8sClient.Update(ctx, live)).To(Succeed())
		reconcileOnce(m)
		_, err = getPod(m)
		Expect(err).NotTo(HaveOccurred())
	})

	It("adopts an existing Service without reassigning its NodePorts", func() {
		m := newNodePortMember("np-adopt", true)
		existing := &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: m.Spec.MemberName, Namespace: m.Namespace},
			Spec: corev1.ServiceSpec{
				Type:     corev1.ServiceTypeNodePort,
				Selector: memberLabels(m),
				Ports: []corev1.ServicePort{
					{Name: "client", Port: 2379, TargetPort: intstr.FromInt32(2379), NodePort: 30011},
					{Name: "peer", Port: 2380, TargetPort: intstr.FromInt32(2380), NodePort: 30012},
				},
			},
		}
		Expect(k8sClient.Create(ctx, existing)).To(Succeed())
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { cleanup(m) })

		reconcileOnce(m)

		svc, err := getService(m)
		Expect(err).NotTo(HaveOccurred())
		clientNP, peerNP := serviceNodePortsOf(svc)
		Expect(clientNP).To(Equal(int32(30011)), "an adopted Service keeps its assignment")
		Expect(peerNP).To(Equal(int32(30012)))
		live := getMember(m)
		Expect(live.Status.ClientNodePort).To(Equal(int32(30011)))
		Expect(live.Status.PeerNodePort).To(Equal(int32(30012)))
	})

	It("removes the Service with the Member", func() {
		m := newNodePortMember("np-delete", true)
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		reconcileOnce(m)
		_, err := getService(m)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Delete(ctx, m)).To(Succeed())
		deadline := time.Now().Add(20 * time.Second)
		for {
			reconcileOnce(m)
			_, svcErr := getService(m)
			memberErr := k8sClient.Get(ctx, keyOf(m), &memberv1alpha1.Member{})
			if svcErr != nil && memberErr != nil {
				break
			}
			if time.Now().After(deadline) {
				Fail("Member and Service were not removed")
			}
			time.Sleep(100 * time.Millisecond)
		}
	})
})

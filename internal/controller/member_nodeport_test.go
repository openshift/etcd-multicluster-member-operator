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
	crclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
)

// newNodePortMember builds a valid Member for the Service/pod envtest cases.
// An unadopted member has no node, address or bootstrap list yet: the shape
// control projects before the pod is scheduled.
func newNodePortMember(name string, adopted bool) *memberv1alpha1.Member {
	initial := []memberv1alpha1.MemberPeer{{Name: name, PeerURL: "https://10.89.0.4:31876"}}
	advertisement := memberv1alpha1.MemberAdvertisement{NodeName: "np-node", Address: fixtureAddress}
	if !adopted {
		initial, advertisement = nil, memberv1alpha1.MemberAdvertisement{}
	}
	return &memberv1alpha1.Member{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace},
		Spec: memberv1alpha1.MemberSpec{
			QuorumName:          "np",
			MemberName:          name,
			Image:               fixtureImage,
			Advertisement:       advertisement,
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
			APIReader: k8sClient, CleanupNamespace: testNamespace,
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

	getConfigMap := func(m *memberv1alpha1.Member) (*corev1.ConfigMap, error) {
		var cm corev1.ConfigMap
		err := k8sClient.Get(ctx, types.NamespacedName{Namespace: m.Namespace, Name: bootstrapConfigMapName(m)}, &cm)
		return &cm, err
	}
	// schedule stands in for the scheduler and kubelet, which envtest lacks:
	// it binds the pod to the node and reports the node IP as the pod's
	// hostIP and its pod IP as status.podIP.
	schedule := func(m *memberv1alpha1.Member, node, hostIP, podIP string) {
		pod, err := getPod(m)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.SubResource("binding").Create(ctx, pod, &corev1.Binding{
			ObjectMeta: metav1.ObjectMeta{Name: pod.Name, Namespace: pod.Namespace},
			Target:     corev1.ObjectReference{Kind: "Node", Name: node},
		})).To(Succeed())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: pod.Namespace, Name: pod.Name}, pod)).To(Succeed())
		pod.Status.Phase = corev1.PodRunning
		pod.Status.HostIP = hostIP
		pod.Status.PodIP = podIP
		Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())
	}

	It("creates the Service, publishes its NodePorts, and advertises them through the bootstrap file", func() {
		m := newNodePortMember("np-start", true)
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { cleanup(m) })

		reconcileOnce(m)

		svc, err := getService(m)
		Expect(err).NotTo(HaveOccurred(), "the Service must exist before the pod")
		clientNP, peerNP := serviceNodePortsOf(svc)
		Expect(clientNP).NotTo(BeZero(), "the API server assigns nodePort synchronously")
		Expect(peerNP).NotTo(BeZero())
		Expect(svc.Spec.ExternalTrafficPolicy).To(Equal(corev1.ServiceExternalTrafficPolicyLocal))

		live := getMember(m)
		Expect(live.Status.ClientNodePort).To(Equal(clientNP))
		Expect(live.Status.PeerNodePort).To(Equal(peerNP))

		pod, err := getPod(m)
		Expect(err).NotTo(HaveOccurred())
		Expect(pod.Spec.HostNetwork).To(BeFalse())

		cm, err := getConfigMap(m)
		Expect(err).NotTo(HaveOccurred(), "the pod mounts the bootstrap ConfigMap, so it exists first")
		Expect(cm.Data["address"]).To(Equal(fixtureAddress))
		Expect(cm.Data["flags"]).To(ContainSubstring(fmt.Sprintf("--advertise-client-urls=https://10.89.0.4:%d\n", clientNP)))
		Expect(cm.Data["flags"]).To(ContainSubstring(fmt.Sprintf("--initial-advertise-peer-urls=https://10.89.0.4:%d\n", peerNP)))
		Expect(cm.Data["flags"]).To(ContainSubstring("--initial-cluster-state=new\n"))
	})

	It("creates the pod before the address is adopted and keeps etcd stopped", func() {
		m := newNodePortMember("np-gate", false)
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { cleanup(m) })

		reconcileOnce(m)
		svc, err := getService(m)
		Expect(err).NotTo(HaveOccurred())
		clientNP, _ := serviceNodePortsOf(svc)
		Expect(clientNP).NotTo(BeZero())

		By("creating an unpinned pod with no address to start from")
		pod, err := getPod(m)
		Expect(err).NotTo(HaveOccurred(), "the pod exists from Member creation: scheduling it is what makes a node appear")
		Expect(pod.Spec.NodeSelector).NotTo(HaveKey("kubernetes.io/hostname"))
		Expect(pod.Spec.Affinity.NodeAffinity).To(BeNil())
		cm, err := getConfigMap(m)
		Expect(err).NotTo(HaveOccurred())
		Expect(cm.Data["address"]).To(BeEmpty(), "an empty file is what holds the gate shut")
		Expect(cm.Data["flags"]).To(BeEmpty())
		podUID := pod.UID

		By("reporting the scheduled pod's node and IP")
		schedule(m, "np-node-a", "10.89.0.9", "10.244.0.9")
		reconcileOnce(m)
		live := getMember(m)
		Expect(live.Status.NodeName).To(Equal("np-node-a"))
		Expect(live.Status.NodeIP).To(Equal("10.89.0.9"))
		cond := meta.FindStatusCondition(live.Status.Conditions, "PodRunning")
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal(reasonAwaitingBootstrap))

		By("opening the gate once the address is adopted, without recreating the pod")
		live.Spec.Advertisement = memberv1alpha1.MemberAdvertisement{NodeName: "np-node-a", Address: "10.89.0.9"}
		live.Spec.InitialCluster = []memberv1alpha1.MemberPeer{
			{Name: m.Name, PeerURL: fmt.Sprintf("https://10.89.0.9:%d", live.Status.PeerNodePort)},
		}
		Expect(k8sClient.Update(ctx, live)).To(Succeed())
		reconcileOnce(m)
		cm, err = getConfigMap(m)
		Expect(err).NotTo(HaveOccurred())
		Expect(cm.Data["address"]).To(Equal("10.89.0.9"))
		pod, err = getPod(m)
		Expect(err).NotTo(HaveOccurred())
		Expect(pod.UID).To(Equal(podUID), "adoption must not recreate the pod it adopts the node of")
	})

	It("reports the scheduled pod's IP and clears it while no pod is scheduled (#42, ND12)", func() {
		m := newNodePortMember("np-podip", false)
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { cleanup(m) })
		reconcileOnce(m)

		By("carrying the pod IP next to the node IP once the pod is scheduled")
		schedule(m, "np-node-b", "10.89.0.9", "10.244.0.33")
		reconcileOnce(m)
		live := getMember(m)
		Expect(live.Status.PodIP).To(Equal("10.244.0.33"))
		Expect(live.Status.NodeName).To(Equal("np-node-b"))
		Expect(live.Status.NodeIP).To(Equal("10.89.0.9"))

		By("following the pod IP alone when the pod reports a new one")
		pod, err := getPod(m)
		Expect(err).NotTo(HaveOccurred())
		pod.Status.PodIP = "10.244.0.34"
		Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())
		reconcileOnce(m)
		Expect(getMember(m).Status.PodIP).To(Equal("10.244.0.34"))

		By("clearing the pod IP once the pod is gone, keeping the last node")
		pod, err = getPod(m)
		Expect(err).NotTo(HaveOccurred())
		// Grace 0: envtest has no kubelet to finalize a terminating pod.
		Expect(k8sClient.Delete(ctx, pod, crclient.GracePeriodSeconds(0))).To(Succeed())
		reconcileOnce(m)
		live = getMember(m)
		Expect(live.Status.PodIP).To(BeEmpty(), "a pod IP names exactly one pod; a recreated pod reports a new one")
		Expect(live.Status.NodeName).To(Equal("np-node-b"), "the node is kept so a recreation reads as pending")
		Expect(live.Status.NodeIP).To(Equal("10.89.0.9"))
	})

	It("re-advertises a moved member by rewriting the bootstrap file, not the pod", func() {
		m := newNodePortMember("np-move", true)
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { cleanup(m) })
		reconcileOnce(m)
		schedule(m, "np-node", fixtureAddress, "10.244.0.21")
		reconcileOnce(m)
		pod, err := getPod(m)
		Expect(err).NotTo(HaveOccurred())
		podUID := pod.UID

		By("a node IP change leaves the pod waiting for re-adoption")
		pod.Status.HostIP = "10.89.0.77"
		Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())
		reconcileOnce(m)
		live := getMember(m)
		Expect(live.Status.NodeIP).To(Equal("10.89.0.77"))
		Expect(meta.FindStatusCondition(live.Status.Conditions, "PodRunning").Reason).To(Equal(reasonAwaitingReadvertise))

		By("control re-adopts the new address")
		live.Spec.Advertisement.Address = "10.89.0.77"
		Expect(k8sClient.Update(ctx, live)).To(Succeed())
		reconcileOnce(m)
		cm, err := getConfigMap(m)
		Expect(err).NotTo(HaveOccurred())
		Expect(cm.Data["address"]).To(Equal("10.89.0.77"))
		Expect(cm.Data["flags"]).To(ContainSubstring("https://10.89.0.77:"))
		pod, err = getPod(m)
		Expect(err).NotTo(HaveOccurred())
		Expect(pod.UID).To(Equal(podUID))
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

var _ = Describe("Member address adoption fields", func() {
	ctx := context.Background()

	It("admits an unadopted member and rejects a half-adopted one", func() {
		m := newNodePortMember("adopt-none", false)
		Expect(k8sClient.Create(ctx, m)).To(Succeed(), "no advertisement: the shape control projects first")
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, m) })

		addressOnly := newNodePortMember("adopt-half-a", false)
		addressOnly.Spec.Advertisement = memberv1alpha1.MemberAdvertisement{Address: fixtureAddress}
		err := k8sClient.Create(ctx, addressOnly)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("spec.advertisement.nodeName"))

		nodeOnly := newNodePortMember("adopt-half-n", false)
		nodeOnly.Spec.Advertisement = memberv1alpha1.MemberAdvertisement{NodeName: "np-node"}
		err = k8sClient.Create(ctx, nodeOnly)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("spec.advertisement.address"))
	})

	It("finds a never-adopted member's data on the node its pod was last seen on", func() {
		m := newNodePortMember("adopt-clean", false)
		Expect(cleanupNode(m)).To(BeEmpty(), "never scheduled: nothing to clean")
		m.Status.NodeName = "seen-node"
		Expect(cleanupNode(m)).To(Equal("seen-node"))
		m.Spec.Advertisement.NodeName = "adopted-node"
		Expect(cleanupNode(m)).To(Equal("adopted-node"))
	})
})

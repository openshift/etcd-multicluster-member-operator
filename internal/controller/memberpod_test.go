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
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
)

const (
	fixtureClientNodePort = 31234
	fixturePeerNodePort   = 31876
)

// fixtureMember builds a minimal Member for pod rendering.
func fixtureMember(clusterState string) *memberv1alpha1.Member {
	return &memberv1alpha1.Member{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster1-dp2", Namespace: "cluster1"},
		Spec: memberv1alpha1.MemberSpec{
			QuorumName:          "cluster1",
			MemberName:          "cluster1-dp2",
			Image:               "quay.io/openshift/origin-etcd@sha256:b525b63b604620a2b6c851917f220c12d3dfe46f35fe8d98ed86e89d2abbf8e5",
			NodeName:            "dp2-worker",
			AdvertisedAddress:   "10.89.0.4",
			InitialClusterToken: "cluster1",
			InitialClusterState: clusterState,
			InitialCluster: []memberv1alpha1.MemberPeer{
				{Name: "cluster1-dp1", PeerURL: "https://10.89.0.3:31876"},
				{Name: "cluster1-dp2", PeerURL: "https://10.89.0.4:31876"},
			},
			TLS: memberv1alpha1.MemberTLS{CASecretName: "cluster1-ca", CertSecretName: "cluster1-dp2-tls"},
		},
		Status: memberv1alpha1.MemberStatus{
			ClientNodePort: fixtureClientNodePort,
			PeerNodePort:   fixturePeerNodePort,
		},
	}
}

// podArg returns the value of one --flag=value in the etcd container.
func podArg(pod *corev1.Pod, flag string) string {
	for _, a := range pod.Spec.Containers[0].Args {
		if len(a) > len(flag)+1 && a[:len(flag)+1] == flag+"=" {
			return a[len(flag)+1:]
		}
	}
	return ""
}

var _ = Describe("memberPod rendering", func() {
	It("runs etcd and probes etcdctl from /usr/bin (OpenShift etcd layout)", func() {
		pod := memberPod(fixtureMember("new"), true, fixtureClientNodePort, fixturePeerNodePort)
		Expect(pod.Spec.Containers).To(HaveLen(1))
		Expect(pod.Spec.Containers[0].Command).To(Equal([]string{"/usr/bin/etcd"}))
		probe := pod.Spec.Containers[0].ReadinessProbe.ProbeHandler.Exec.Command
		Expect(probe[0]).To(Equal("/usr/bin/etcdctl"))
	})

	It("is pod-network and pinned to the member's node", func() {
		pod := memberPod(fixtureMember("new"), true, fixtureClientNodePort, fixturePeerNodePort)
		Expect(pod.Spec.HostNetwork).To(BeFalse(), "members no longer bind the node's ports")
		Expect(pod.Spec.DNSPolicy).To(Equal(corev1.DNSClusterFirst))
		Expect(pod.Spec.NodeSelector).To(HaveKeyWithValue("kubernetes.io/hostname", "dp2-worker"))
	})

	It("listens on the pod ports and advertises the assigned NodePorts", func() {
		pod := memberPod(fixtureMember("new"), true, fixtureClientNodePort, fixturePeerNodePort)
		Expect(podArg(pod, "--listen-client-urls")).To(Equal("https://0.0.0.0:2379"))
		Expect(podArg(pod, "--advertise-client-urls")).To(Equal("https://10.89.0.4:31234"))
		Expect(podArg(pod, "--listen-peer-urls")).To(Equal("https://0.0.0.0:2380"))
		Expect(podArg(pod, "--initial-advertise-peer-urls")).To(Equal("https://10.89.0.4:31876"))
	})

	It("honours explicit pod ports while still advertising the NodePorts", func() {
		m := fixtureMember("new")
		m.Spec.ClientPort, m.Spec.PeerPort = 12379, 12380
		pod := memberPod(m, true, fixtureClientNodePort, fixturePeerNodePort)
		Expect(podArg(pod, "--listen-client-urls")).To(Equal("https://0.0.0.0:12379"))
		Expect(podArg(pod, "--listen-peer-urls")).To(Equal("https://0.0.0.0:12380"))
		Expect(podArg(pod, "--advertise-client-urls")).To(Equal("https://10.89.0.4:31234"))
		Expect(podArg(pod, "--initial-advertise-peer-urls")).To(Equal("https://10.89.0.4:31876"))
	})

	It("readiness-probes the member's advertised client URL", func() {
		pod := memberPod(fixtureMember("new"), true, fixtureClientNodePort, fixturePeerNodePort)
		probe := pod.Spec.Containers[0].ReadinessProbe.ProbeHandler.Exec.Command
		Expect(probe).To(ContainElement("--endpoints=https://10.89.0.4:31234"))
	})

	It("renders no wipe init container for a founding member", func() {
		pod := memberPod(fixtureMember("new"), false, fixtureClientNodePort, fixturePeerNodePort)
		Expect(pod.Spec.InitContainers).To(BeEmpty())
	})

	It("renders the one-shot wipe init container for a joining member", func() {
		m := fixtureMember("existing")
		pod := memberPod(m, false, fixtureClientNodePort, fixturePeerNodePort)
		Expect(pod.Spec.InitContainers).To(HaveLen(1))
		init := pod.Spec.InitContainers[0]
		Expect(init.Name).To(Equal("wipe-stale-data"))
		Expect(init.Image).To(Equal(m.Spec.Image), "the wipe must use the operand image itself")
		Expect(init.VolumeMounts[0].Name).To(Equal("data"))
		Expect(init.Command).To(ContainElement(ContainSubstring("find")))
		// The wipe decision arrives via the downward API, not the spec.
		var wiped *corev1.EnvVar
		for i := range init.Env {
			if init.Env[i].Name == "MEMBER_DATA_WIPED" {
				wiped = &init.Env[i]
			}
		}
		Expect(wiped).NotTo(BeNil())
		Expect(wiped.ValueFrom.FieldRef.FieldPath).To(ContainSubstring(dataWipedAnnotation))
	})

	It("marks only the first pod for this CR as not yet wiped", func() {
		first := memberPod(fixtureMember("existing"), false, fixtureClientNodePort, fixturePeerNodePort)
		Expect(first.Annotations[dataWipedAnnotation]).To(Equal("false"))
		later := memberPod(fixtureMember("existing"), true, fixtureClientNodePort, fixturePeerNodePort)
		Expect(later.Annotations[dataWipedAnnotation]).To(Equal("true"))
	})

	It("keeps the rendered spec hash independent of the wipe decision", func() {
		// The annotation carries the one-shot state; the spec (and so
		// podTemplateHash) must not, or every join would drift-recreate
		// its pod and node reboots could re-wipe a live member.
		wipe := memberPod(fixtureMember("existing"), false, fixtureClientNodePort, fixturePeerNodePort)
		keep := memberPod(fixtureMember("existing"), true, fixtureClientNodePort, fixturePeerNodePort)
		Expect(podTemplateHash(wipe)).To(Equal(podTemplateHash(keep)))
	})

	It("defaults the hostPath under /var/lib/kubelet when dataDir is omitted", func() {
		pod := memberPod(fixtureMember("new"), true, fixtureClientNodePort, fixturePeerNodePort)
		var path string
		for _, v := range pod.Spec.Volumes {
			if v.Name == "data" {
				path = v.HostPath.Path
			}
		}
		Expect(path).To(Equal("/var/lib/kubelet/etcd-multicluster/cluster1/cluster1-dp2"))
		Expect(path).To(Equal(memberv1alpha1.DefaultDataDir("cluster1", "cluster1-dp2")))
	})

	It("honours an explicit dataDir", func() {
		m := fixtureMember("new")
		m.Spec.DataDir = "/mnt/fast/etcd"
		pod := memberPod(m, true, fixtureClientNodePort, fixturePeerNodePort)
		for _, v := range pod.Spec.Volumes {
			if v.Name == "data" {
				Expect(v.HostPath.Path).To(Equal("/mnt/fast/etcd"))
			}
		}
	})

	It("runs on ordinary workers: no control-plane toleration", func() {
		pod := memberPod(fixtureMember("new"), true, fixtureClientNodePort, fixturePeerNodePort)
		Expect(pod.Spec.Tolerations).To(BeEmpty())
	})
})

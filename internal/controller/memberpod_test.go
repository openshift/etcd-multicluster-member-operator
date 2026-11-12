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
	"k8s.io/apimachinery/pkg/api/resource"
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

// podVolume returns the pod volume with the given name, or nil.
func podVolume(pod *corev1.Pod, name string) *corev1.Volume {
	for i := range pod.Spec.Volumes {
		if pod.Spec.Volumes[i].Name == name {
			return &pod.Spec.Volumes[i]
		}
	}
	return nil
}

// dataClaimTemplate is the statefulset-shaped data claim an aws Dataplane
// carries: a gp3 class, one writer, 8Gi.
func dataClaimTemplate() memberv1alpha1.MemberVolumeClaimTemplate {
	return memberv1alpha1.MemberVolumeClaimTemplate{
		Name: dataClaimName,
		Spec: &corev1.PersistentVolumeClaimSpec{
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			StorageClassName: new("etcd-gp3"),
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("8Gi")},
			},
		},
	}
}

// fixturePVCBackedMember builds the same member, backed by a data claim.
func fixturePVCBackedMember(clusterState string) *memberv1alpha1.Member {
	m := fixtureMember(clusterState)
	m.Spec.VolumeClaimTemplates = []memberv1alpha1.MemberVolumeClaimTemplate{dataClaimTemplate()}
	return m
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
		Expect(init.VolumeMounts[0].Name).To(Equal(dataClaimName))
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
			if v.Name == dataClaimName {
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
			if v.Name == dataClaimName {
				Expect(v.HostPath.Path).To(Equal("/mnt/fast/etcd"))
			}
		}
	})

	It("skips the peer client-cert SAN check for every backing", func() {
		// Uniform peer path (ADR-0032 D6): the member Service uses
		// Cluster traffic policy for both backings, so kube-proxy SNATs peer
		// connections and etcd's SAN-vs-source check can never pass. The CA
		// chain and --peer-client-cert-auth still authenticate peers.
		Expect(podArg(memberPod(fixtureMember("new"), true, fixtureClientNodePort, fixturePeerNodePort),
			"--peer-skip-client-san-verification")).To(Equal("true"))
		Expect(podArg(memberPod(fixturePVCBackedMember("new"), true, fixtureClientNodePort, fixturePeerNodePort),
			"--peer-skip-client-san-verification")).To(Equal("true"))
	})

	It("keeps the hostPath data volume and the hostname pin without templates", func() {
		// Regression guard: the hostPath default is untouched by the PVC
		// path — a member is one backing or the other, never both.
		pod := memberPod(fixtureMember("new"), true, fixtureClientNodePort, fixturePeerNodePort)
		data := podVolume(pod, dataClaimName)
		Expect(data).NotTo(BeNil())
		Expect(data.HostPath).NotTo(BeNil())
		Expect(data.PersistentVolumeClaim).To(BeNil())
		Expect(pod.Spec.NodeSelector).To(HaveKeyWithValue("kubernetes.io/hostname", "dp2-worker"))
		Expect(podArg(pod, "--data-dir")).To(Equal(memberData))
	})

	It("mounts the data claim and drops the hostPath and the node pin when templates are set", func() {
		m := fixturePVCBackedMember("new")
		// Even if a control operator bug left dataDir set, the claim wins:
		// there is no host path in a PVC-backed member (B2).
		m.Spec.DataDir = "/var/lib/kubelet/etcd-multicluster/ignored"

		pod := memberPod(m, true, fixtureClientNodePort, fixturePeerNodePort)

		data := podVolume(pod, dataClaimName)
		Expect(data).NotTo(BeNil())
		Expect(data.HostPath).To(BeNil(), "a PVC-backed member mounts no host path")
		Expect(data.PersistentVolumeClaim).NotTo(BeNil())
		Expect(data.PersistentVolumeClaim.ClaimName).To(Equal("cluster1-dp2-data"),
			"claims are named <memberName>-<claimName>, the statefulset convention")
		Expect(data.PersistentVolumeClaim.ReadOnly).To(BeFalse())

		Expect(pod.Spec.NodeSelector).To(BeEmpty(),
			"the pod must be free to reschedule; the bound PV's zone drives placement")

		var mount *corev1.VolumeMount
		for i := range pod.Spec.Containers[0].VolumeMounts {
			if pod.Spec.Containers[0].VolumeMounts[i].Name == dataClaimName {
				mount = &pod.Spec.Containers[0].VolumeMounts[i]
			}
		}
		Expect(mount).NotTo(BeNil())
		Expect(mount.MountPath).To(Equal(memberData))
		Expect(podArg(pod, "--data-dir")).To(Equal(memberData),
			"etcd's data dir is always the in-pod mount, never spec.dataDir")
	})

	It("keeps the join wipe on the in-pod data path under a PVC backing", func() {
		// B3: the wipe init container operates on memberData, which the
		// claim is mounted at — identical behavior under either backing.
		m := fixturePVCBackedMember("existing")
		pod := memberPod(m, false, fixtureClientNodePort, fixturePeerNodePort)
		Expect(pod.Spec.InitContainers).To(HaveLen(1))
		init := pod.Spec.InitContainers[0]
		Expect(init.VolumeMounts).To(ContainElement(corev1.VolumeMount{Name: dataClaimName, MountPath: memberData}))
		Expect(init.Env).To(ContainElement(corev1.EnvVar{Name: "MEMBER_DATA_DIR", Value: memberData}))
	})

	It("renders a stable and backing-specific spec hash", func() {
		pvcHash := podTemplateHash(memberPod(fixturePVCBackedMember("new"), true, fixtureClientNodePort, fixturePeerNodePort))
		hostHash := podTemplateHash(memberPod(fixtureMember("new"), true, fixtureClientNodePort, fixturePeerNodePort))
		Expect(pvcHash).NotTo(BeEmpty())
		Expect(pvcHash).NotTo(Equal(hostHash), "the backing is part of the rendered spec")
		Expect(podTemplateHash(memberPod(fixturePVCBackedMember("new"), true, fixtureClientNodePort, fixturePeerNodePort))).
			To(Equal(pvcHash), "rendering must be deterministic")
	})

	Context("with spec.zone (#8)", func() {
		const zone = "us-east-2b"

		It("constrains a PVC-backed member to the zone and does not pin a node", func() {
			m := fixturePVCBackedMember("new")
			m.Spec.Zone = zone
			pod := memberPod(m, true, fixtureClientNodePort, fixturePeerNodePort)
			Expect(pod.Spec.NodeSelector).To(Equal(map[string]string{"topology.kubernetes.io/zone": zone}))
			Expect(pod.Spec.NodeSelector).NotTo(HaveKey("kubernetes.io/hostname"))
		})

		It("renders a PVC-backed member without a zone exactly as before", func() {
			m := fixturePVCBackedMember("new")
			unzoned := memberPod(m, true, fixtureClientNodePort, fixturePeerNodePort)
			Expect(unzoned.Spec.NodeSelector).To(BeNil(), "no zone, no selector: the pre-#8 render")
			m.Spec.Zone = zone
			zoned := memberPod(m, true, fixtureClientNodePort, fixturePeerNodePort)
			Expect(podTemplateHash(zoned)).NotTo(Equal(podTemplateHash(unzoned)),
				"the zone is part of the rendered spec; it rolls out through replacement")
		})

		It("adds the zone next to the hostname pin on a hostPath member", func() {
			m := fixtureMember("new")
			m.Spec.Zone = zone
			pod := memberPod(m, true, fixtureClientNodePort, fixturePeerNodePort)
			Expect(pod.Spec.NodeSelector).To(Equal(map[string]string{
				"kubernetes.io/hostname":      m.Spec.NodeName,
				"topology.kubernetes.io/zone": zone,
			}))
		})

		It("pins a hostPath member by hostname alone without a zone", func() {
			m := fixtureMember("new")
			pod := memberPod(m, true, fixtureClientNodePort, fixturePeerNodePort)
			Expect(pod.Spec.NodeSelector).To(Equal(map[string]string{"kubernetes.io/hostname": m.Spec.NodeName}))
		})
	})

	It("runs on ordinary workers: no control-plane toleration", func() {
		pod := memberPod(fixtureMember("new"), true, fixtureClientNodePort, fixturePeerNodePort)
		Expect(pod.Spec.Tolerations).To(BeEmpty())
	})
})

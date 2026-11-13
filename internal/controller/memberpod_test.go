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
	fixtureAddress        = "10.89.0.4"
	// fixtureImage is the pinned origin-etcd digest the fixtures carry; the
	// value is irrelevant to rendering assertions, its presence is not.
	fixtureImage = "quay.io/openshift/origin-etcd@sha256:b525b63b604620a2b6c851917f220c12d3dfe46f35fe8d98ed86e89d2abbf8e5"
	// fixtureQuorum is the quorum name the fixtures belong to.
	fixtureQuorum = "cluster1"
	// fixtureMemberName is the member name the fixtures carry.
	fixtureMemberName = "cluster1-dp2"
)

// fixtureMember builds a minimal Member for pod rendering.
func fixtureMember(clusterState string) *memberv1alpha1.Member {
	return &memberv1alpha1.Member{
		ObjectMeta: metav1.ObjectMeta{Name: fixtureMemberName, Namespace: fixtureQuorum, UID: "uid-cluster1-dp2"},
		Spec: memberv1alpha1.MemberSpec{
			QuorumName:          fixtureQuorum,
			MemberName:          fixtureMemberName,
			Image:               fixtureImage,
			Advertisement:       memberv1alpha1.MemberAdvertisement{NodeName: "dp2-worker", Address: fixtureAddress},
			InitialClusterToken: fixtureQuorum,
			InitialClusterState: clusterState,
			InitialCluster: []memberv1alpha1.MemberPeer{
				{Name: "cluster1-dp1", PeerURL: "https://10.89.0.3:31876"},
				{Name: fixtureMemberName, PeerURL: "https://10.89.0.4:31876"},
			},
			TLS: memberv1alpha1.MemberTLS{CASecretName: "cluster1-ca", CertSecretName: "cluster1-dp2-tls"},
		},
		Status: memberv1alpha1.MemberStatus{
			ClientNodePort: fixtureClientNodePort,
			PeerNodePort:   fixturePeerNodePort,
		},
	}
}

// bootstrapArg returns the value of one --flag=value the gate appends from the
// bootstrap ConfigMap: the flags that carry the adopted address.
func bootstrapArg(m *memberv1alpha1.Member, flag string) string {
	for _, a := range bootstrapFlags(m, fixtureClientNodePort, fixturePeerNodePort) {
		if len(a) > len(flag)+1 && a[:len(flag)+1] == flag+"=" {
			return a[len(flag)+1:]
		}
	}
	return ""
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
		pod := memberPod(fixtureMember("new"), true, fixtureClientNodePort)
		Expect(pod.Spec.Containers).To(HaveLen(1))
		cmd := pod.Spec.Containers[0].Command
		Expect(cmd[0]).To(Equal("/usr/bin/sh"), "etcd starts through the bootstrap gate")
		Expect(cmd[2]).To(ContainSubstring("exec /usr/bin/etcd "))
		probe := pod.Spec.Containers[0].ReadinessProbe.Exec.Command
		Expect(probe[2]).To(ContainSubstring("exec /usr/bin/etcdctl"))
	})

	It("is pod-network and pinned to the member's node", func() {
		pod := memberPod(fixtureMember("new"), true, fixtureClientNodePort)
		Expect(pod.Spec.HostNetwork).To(BeFalse(), "members no longer bind the node's ports")
		Expect(pod.Spec.DNSPolicy).To(Equal(corev1.DNSClusterFirst))
		Expect(pod.Spec.NodeSelector).To(HaveKeyWithValue("kubernetes.io/hostname", "dp2-worker"))
	})

	It("listens on the pod ports and advertises the assigned NodePorts", func() {
		pod := memberPod(fixtureMember("new"), true, fixtureClientNodePort)
		Expect(podArg(pod, "--listen-client-urls")).To(Equal("https://0.0.0.0:2379"))
		Expect(podArg(pod, "--listen-peer-urls")).To(Equal("https://0.0.0.0:2380"))
		Expect(podArg(pod, "--advertise-client-urls")).To(BeEmpty(), "the address is not in the pod spec")
		Expect(bootstrapArg(fixtureMember("new"), "--advertise-client-urls")).To(Equal("https://10.89.0.4:31234"))
		Expect(bootstrapArg(fixtureMember("new"), "--initial-advertise-peer-urls")).To(Equal("https://10.89.0.4:31876"))
	})

	It("honours explicit pod ports while still advertising the NodePorts", func() {
		m := fixtureMember("new")
		m.Spec.ClientPort, m.Spec.PeerPort = 12379, 12380
		pod := memberPod(m, true, fixtureClientNodePort)
		Expect(podArg(pod, "--listen-client-urls")).To(Equal("https://0.0.0.0:12379"))
		Expect(podArg(pod, "--listen-peer-urls")).To(Equal("https://0.0.0.0:12380"))
		Expect(bootstrapArg(m, "--advertise-client-urls")).To(Equal("https://10.89.0.4:31234"))
		Expect(bootstrapArg(m, "--initial-advertise-peer-urls")).To(Equal("https://10.89.0.4:31876"))
	})

	It("readiness-probes the client NodePort on the pod's own node IP", func() {
		pod := memberPod(fixtureMember("new"), true, fixtureClientNodePort)
		probe := pod.Spec.Containers[0].ReadinessProbe.Exec.Command
		Expect(probe[2]).To(ContainSubstring(`--endpoints="https://${NODE_IP}:31234"`))
	})

	It("renders no wipe init container for a founding member", func() {
		pod := memberPod(fixtureMember("new"), false, fixtureClientNodePort)
		Expect(pod.Spec.InitContainers).To(BeEmpty())
	})

	It("renders the one-shot wipe init container for a joining member", func() {
		m := fixtureMember("existing")
		pod := memberPod(m, false, fixtureClientNodePort)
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
		first := memberPod(fixtureMember("existing"), false, fixtureClientNodePort)
		Expect(first.Annotations[dataWipedAnnotation]).To(Equal("false"))
		later := memberPod(fixtureMember("existing"), true, fixtureClientNodePort)
		Expect(later.Annotations[dataWipedAnnotation]).To(Equal("true"))
	})

	It("keeps the rendered spec hash independent of the wipe decision", func() {
		// The annotation carries the one-shot state; the spec (and so
		// podTemplateHash) must not, or every join would drift-recreate
		// its pod and node reboots could re-wipe a live member.
		wipe := memberPod(fixtureMember("existing"), false, fixtureClientNodePort)
		keep := memberPod(fixtureMember("existing"), true, fixtureClientNodePort)
		Expect(podTemplateHash(wipe)).To(Equal(podTemplateHash(keep)))
	})

	It("defaults the hostPath under /var/lib/kubelet when dataDir is omitted", func() {
		pod := memberPod(fixtureMember("new"), true, fixtureClientNodePort)
		var path string
		for _, v := range pod.Spec.Volumes {
			if v.Name == dataClaimName {
				path = v.HostPath.Path
			}
		}
		Expect(path).To(Equal("/var/lib/kubelet/etcd-multicluster/cluster1/cluster1-dp2"))
		Expect(path).To(Equal(memberv1alpha1.DefaultDataDir(fixtureQuorum, fixtureMemberName)))
	})

	It("honours an explicit dataDir", func() {
		m := fixtureMember("new")
		m.Spec.DataDir = "/mnt/fast/etcd"
		pod := memberPod(m, true, fixtureClientNodePort)
		for _, v := range pod.Spec.Volumes {
			if v.Name == dataClaimName {
				Expect(v.HostPath.Path).To(Equal("/mnt/fast/etcd"))
			}
		}
	})

	It("renders no peer SAN-verification skip for any backing", func() {
		// The peer SAN check is on (ADR-0036): the Service is Local, the
		// inbound source is the dialing member's node IP, and that IP is its
		// certificate's SAN. The CA chain and --peer-client-cert-auth still
		// authenticate peers on top of it.
		for _, m := range []*memberv1alpha1.Member{fixtureMember("new"), fixturePVCBackedMember("new")} {
			pod := memberPod(m, true, fixtureClientNodePort)
			Expect(pod.Spec.Containers[0].Args).NotTo(ContainElement(ContainSubstring("skip-client-san")))
			Expect(pod.Spec.Containers[0].Command).NotTo(ContainElement(ContainSubstring("skip-client-san")))
			Expect(podArg(pod, "--peer-client-cert-auth")).To(Equal("true"))
		}
	})

	It("keeps the hostPath data volume and the hostname pin without templates", func() {
		// Regression guard: the hostPath default is untouched by the PVC
		// path — a member is one backing or the other, never both.
		pod := memberPod(fixtureMember("new"), true, fixtureClientNodePort)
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

		pod := memberPod(m, true, fixtureClientNodePort)

		data := podVolume(pod, dataClaimName)
		Expect(data).NotTo(BeNil())
		Expect(data.HostPath).To(BeNil(), "a PVC-backed member mounts no host path")
		Expect(data.PersistentVolumeClaim).NotTo(BeNil())
		Expect(data.PersistentVolumeClaim.ClaimName).To(Equal("cluster1-dp2-data"),
			"claims are named <memberName>-<claimName>, the statefulset convention")
		Expect(data.PersistentVolumeClaim.ReadOnly).To(BeFalse())

		Expect(pod.Spec.NodeSelector).To(BeEmpty(),
			"the pod must be free to reschedule; the bound PV's zone drives placement")
		Expect(pod.Spec.Affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution).To(HaveLen(1),
			"an adopted PVC member only PREFERS its node")
		Expect(pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution).To(BeNil())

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
		pod := memberPod(m, false, fixtureClientNodePort)
		Expect(pod.Spec.InitContainers).To(HaveLen(1))
		init := pod.Spec.InitContainers[0]
		Expect(init.VolumeMounts).To(ContainElement(corev1.VolumeMount{Name: dataClaimName, MountPath: memberData}))
		Expect(init.Env).To(ContainElement(corev1.EnvVar{Name: "MEMBER_DATA_DIR", Value: memberData}))
	})

	It("renders a stable and backing-specific spec hash", func() {
		pvcHash := podTemplateHash(memberPod(fixturePVCBackedMember("new"), true, fixtureClientNodePort))
		hostHash := podTemplateHash(memberPod(fixtureMember("new"), true, fixtureClientNodePort))
		Expect(pvcHash).NotTo(BeEmpty())
		Expect(pvcHash).NotTo(Equal(hostHash), "the backing is part of the rendered spec")
		Expect(podTemplateHash(memberPod(fixturePVCBackedMember("new"), true, fixtureClientNodePort))).
			To(Equal(pvcHash), "rendering must be deterministic")
	})

	Context("with spec.zone (#8)", func() {
		const zone = "us-east-2b"

		It("constrains a PVC-backed member to the zone and does not pin a node", func() {
			m := fixturePVCBackedMember("new")
			m.Spec.Zone = zone
			pod := memberPod(m, true, fixtureClientNodePort)
			Expect(pod.Spec.NodeSelector).To(Equal(map[string]string{"topology.kubernetes.io/zone": zone}))
			Expect(pod.Spec.NodeSelector).NotTo(HaveKey("kubernetes.io/hostname"))
		})

		It("renders a PVC-backed member without a zone exactly as before", func() {
			m := fixturePVCBackedMember("new")
			unzoned := memberPod(m, true, fixtureClientNodePort)
			Expect(unzoned.Spec.NodeSelector).To(BeNil(), "no zone, no selector: the pre-#8 render")
			m.Spec.Zone = zone
			zoned := memberPod(m, true, fixtureClientNodePort)
			Expect(podTemplateHash(zoned)).NotTo(Equal(podTemplateHash(unzoned)),
				"the zone is part of the rendered spec; it rolls out through replacement")
		})

		It("adds the zone next to the hostname pin on a hostPath member", func() {
			m := fixtureMember("new")
			m.Spec.Zone = zone
			pod := memberPod(m, true, fixtureClientNodePort)
			Expect(pod.Spec.NodeSelector).To(Equal(map[string]string{
				"kubernetes.io/hostname":      m.Spec.Advertisement.NodeName,
				"topology.kubernetes.io/zone": zone,
			}))
		})

		It("pins a hostPath member by hostname alone without a zone", func() {
			m := fixtureMember("new")
			pod := memberPod(m, true, fixtureClientNodePort)
			Expect(pod.Spec.NodeSelector).To(Equal(map[string]string{"kubernetes.io/hostname": m.Spec.Advertisement.NodeName}))
		})
	})

	It("runs on ordinary workers: no control-plane toleration", func() {
		pod := memberPod(fixtureMember("new"), true, fixtureClientNodePort)
		Expect(pod.Spec.Tolerations).To(BeEmpty())
	})
})

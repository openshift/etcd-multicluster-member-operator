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

	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-member-operator/pkg/etcdbinary"
)

const (
	fixtureClientNodePort = 31234
	fixturePeerNodePort   = 31876
	fixtureAddress        = "10.89.0.4"
	// fixtureImage is the pinned composed-index digest (the V2 rung of the
	// superproject's committed cache) the fixtures carry; the value is
	// irrelevant to rendering assertions, its presence is not.
	fixtureImage = "kind-registry:5000/etcd-payload@sha256:35ff01f47f14cc9f732b3da4d9be9d16281d9c5750a45c6f019a761a17bd06a4"
	// fixtureDriftImage is another rung of the same cache: a DIFFERENT
	// image the drift fixtures roll onto, distinct from fixtureImage so a
	// hash mismatch is a real render change.
	fixtureDriftImage = "kind-registry:5000/etcd-payload@sha256:30e9ecc408135b3ed3d40dc026af7c8bba1392d84b07a2e7f7dbf3491012a95c"
	// fixtureQuorum is the quorum name the fixtures belong to.
	fixtureQuorum = "cluster1"
	// fixtureMemberName is the member name the fixtures carry.
	fixtureMemberName = "cluster1-dp2"
	// fixturePredecessorUID is the UID of the Member a fixture replaced.
	fixturePredecessorUID = "uid-predecessor"
	// fixtureFailedSuccessorUID is the UID of the failed successor a
	// rollback fixture replaced (#15).
	fixtureFailedSuccessorUID = "uid-failed-successor"
	// fixtureRestoreSecret names the restore Secret a restoring fixture
	// carries (#6): the fixed namespace-local name.
	fixtureRestoreSecret = "restore-snapshot"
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

// fixtureRestoreMember builds a founding member created to restore a
// snapshot (#6): the same member with spec.restore naming the restore
// Secret.
func fixtureRestoreMember() *memberv1alpha1.Member {
	m := fixtureMember("new")
	m.Spec.Restore = memberv1alpha1.MemberRestore{SecretName: fixtureRestoreSecret}
	return m
}

var _ = Describe("memberPod rendering", func() {
	It("runs etcd and probes etcdctl from /usr/bin (OpenShift etcd layout)", func() {
		pod := memberPod(fixtureMember("new"), true, fixtureClientNodePort, "")
		Expect(pod.Spec.Containers).To(HaveLen(1))
		cmd := pod.Spec.Containers[0].Command
		Expect(cmd[0]).To(Equal("/usr/bin/sh"), "etcd starts through the bootstrap gate")
		Expect(cmd[2]).To(ContainSubstring("exec /usr/bin/etcd "))
		probe := pod.Spec.Containers[0].ReadinessProbe.Exec.Command
		Expect(probe[2]).To(ContainSubstring("exec /usr/bin/etcdctl"))
	})

	It("is pod-network and pinned to the member's node", func() {
		pod := memberPod(fixtureMember("new"), true, fixtureClientNodePort, "")
		Expect(pod.Spec.HostNetwork).To(BeFalse(), "members no longer bind the node's ports")
		Expect(pod.Spec.DNSPolicy).To(Equal(corev1.DNSClusterFirst))
		Expect(pod.Spec.NodeSelector).To(HaveKeyWithValue("kubernetes.io/hostname", "dp2-worker"))
	})

	It("listens on the pod ports and advertises the assigned NodePorts", func() {
		pod := memberPod(fixtureMember("new"), true, fixtureClientNodePort, "")
		Expect(podArg(pod, "--listen-client-urls")).To(Equal("https://0.0.0.0:2379"))
		Expect(podArg(pod, "--listen-peer-urls")).To(Equal("https://0.0.0.0:2380"))
		Expect(podArg(pod, "--advertise-client-urls")).To(BeEmpty(), "the address is not in the pod spec")
		Expect(bootstrapArg(fixtureMember("new"), "--advertise-client-urls")).To(Equal("https://10.89.0.4:31234"))
		Expect(bootstrapArg(fixtureMember("new"), "--initial-advertise-peer-urls")).To(Equal("https://10.89.0.4:31876"))
	})

	It("honours explicit pod ports while still advertising the NodePorts", func() {
		m := fixtureMember("new")
		m.Spec.ClientPort, m.Spec.PeerPort = 12379, 12380
		pod := memberPod(m, true, fixtureClientNodePort, "")
		Expect(podArg(pod, "--listen-client-urls")).To(Equal("https://0.0.0.0:12379"))
		Expect(podArg(pod, "--listen-peer-urls")).To(Equal("https://0.0.0.0:12380"))
		Expect(bootstrapArg(m, "--advertise-client-urls")).To(Equal("https://10.89.0.4:31234"))
		Expect(bootstrapArg(m, "--initial-advertise-peer-urls")).To(Equal("https://10.89.0.4:31876"))
	})

	It("readiness-probes the client NodePort on the pod's own node IP", func() {
		pod := memberPod(fixtureMember("new"), true, fixtureClientNodePort, "")
		probe := pod.Spec.Containers[0].ReadinessProbe.Exec.Command
		Expect(probe[2]).To(ContainSubstring(`--endpoints="https://${NODE_IP}:31234"`))
	})

	It("renders the one-shot data wipe on every member pod, founders and joiners alike (#4)", func() {
		for _, m := range []*memberv1alpha1.Member{
			fixtureMember("new"), fixtureMember("existing"), fixtureMember(""),
			fixturePVCBackedMember("new"), fixturePVCBackedMember("existing"),
		} {
			pod := memberPod(m, false, fixtureClientNodePort, "")
			Expect(pod.Spec.InitContainers).To(HaveLen(2))
			Expect(pod.Spec.InitContainers[0].Name).To(Equal(etcdVersionContainer))
			wipe := pod.Spec.InitContainers[1]
			Expect(wipe.Name).To(Equal("wipe-stale-data"))
			Expect(wipe.Image).To(Equal(m.Spec.Image), "the wipe must use the operand image itself")
			Expect(wipe.VolumeMounts).To(Equal([]corev1.VolumeMount{{Name: dataClaimName, MountPath: memberData}}),
				"the wipe mounts only the member's own data volume")
			Expect(wipe.Command).To(ContainElement(ContainSubstring("find")))
			// The wipe decision arrives via the downward API, not the spec.
			var wiped *corev1.EnvVar
			for i := range wipe.Env {
				if wipe.Env[i].Name == "MEMBER_DATA_WIPED" {
					wiped = &wipe.Env[i]
				}
			}
			Expect(wiped).NotTo(BeNil())
			Expect(wiped.ValueFrom.FieldRef.FieldPath).To(ContainSubstring(dataWipedAnnotation))
		}
	})

	It("sets no securityContext on any container, so a PVC member admits under restricted-v2", func() {
		for _, m := range []*memberv1alpha1.Member{fixtureMember("new"), fixturePVCBackedMember("existing"), fixtureRestoreMember()} {
			pod := memberPod(m, false, fixtureClientNodePort, "")
			Expect(pod.Spec.SecurityContext).To(BeNil())
			for _, c := range append(append([]corev1.Container{}, pod.Spec.InitContainers...), pod.Spec.Containers...) {
				Expect(c.SecurityContext).To(BeNil(), "container %s must inherit the pod's admission", c.Name)
			}
		}
	})

	Context("with spec.restore (#6)", func() {
		It("mounts the restore Secret read-only, optionally, and expects a restore", func() {
			pod := memberPod(fixtureRestoreMember(), true, fixtureClientNodePort, "")
			vol := podVolume(pod, restoreVolumeName)
			Expect(vol).NotTo(BeNil())
			Expect(vol.Secret).NotTo(BeNil())
			Expect(vol.Secret.SecretName).To(Equal(fixtureRestoreSecret))
			Expect(vol.Secret.Optional).To(Equal(new(true)),
				"the control operator deletes the Secret once the restore has succeeded; a required volume would wedge every later pod")
			var mount *corev1.VolumeMount
			for i := range pod.Spec.Containers[0].VolumeMounts {
				if pod.Spec.Containers[0].VolumeMounts[i].Name == restoreVolumeName {
					mount = &pod.Spec.Containers[0].VolumeMounts[i]
				}
			}
			Expect(mount).NotTo(BeNil())
			Expect(mount.MountPath).To(Equal(restoreDir))
			Expect(mount.ReadOnly).To(BeTrue())
			Expect(pod.Spec.Containers[0].Env).To(ContainElement(corev1.EnvVar{Name: restoreExpectedEnv, Value: restoreExpectedTrue}),
				"the gate fails closed while the restore Secret does not exist yet")
		})

		It("renders no restore volume and no RESTORE_EXPECTED without spec.restore", func() {
			pod := memberPod(fixtureMember("new"), true, fixtureClientNodePort, "")
			Expect(podVolume(pod, restoreVolumeName)).To(BeNil(), "a member that restores nothing mounts no restore Secret")
			for _, e := range pod.Spec.Containers[0].Env {
				Expect(e.Name).NotTo(Equal(restoreExpectedEnv))
			}
		})

		It("drifts the pod template hash, so the restore volume rolls out through replacement", func() {
			plain := memberPod(fixtureMember("new"), true, fixtureClientNodePort, "")
			restoring := memberPod(fixtureRestoreMember(), true, fixtureClientNodePort, "")
			Expect(podTemplateHash(restoring)).NotTo(Equal(podTemplateHash(plain)))
		})
	})

	Context("bootstrapConfigMap restore metadata (#6)", func() {
		It("publishes the restore scalars once the member is adopted", func() {
			cm := bootstrapConfigMap(fixtureRestoreMember(), fixtureClientNodePort, fixturePeerNodePort)
			Expect(cm.Data["address"]).To(Equal(fixtureAddress), "the existing keys are untouched")
			Expect(cm.Data["flags"]).To(ContainSubstring("--initial-cluster-state=new"))
			Expect(cm.Data["member-name"]).To(Equal(fixtureMemberName))
			Expect(cm.Data["peer-url"]).To(Equal("https://10.89.0.4:31876"))
			Expect(cm.Data["initial-cluster"]).To(Equal("cluster1-dp1=https://10.89.0.3:31876,cluster1-dp2=https://10.89.0.4:31876"))
			Expect(cm.Data["initial-cluster-token"]).To(Equal(fixtureQuorum))
		})

		It("withholds the restore scalars while the member is unadopted", func() {
			m := fixtureRestoreMember()
			m.Spec.Advertisement, m.Spec.InitialCluster = memberv1alpha1.MemberAdvertisement{}, nil
			cm := bootstrapConfigMap(m, fixtureClientNodePort, fixturePeerNodePort)
			Expect(cm.Data).To(Equal(map[string]string{"address": "", "flags": ""}),
				"the restore scalars arrive with adoption, like the address does")
		})
	})

	It("marks only the first pod for this CR as not yet wiped", func() {
		first := memberPod(fixtureMember("existing"), false, fixtureClientNodePort, "")
		Expect(first.Annotations[dataWipedAnnotation]).To(Equal("false"))
		later := memberPod(fixtureMember("existing"), true, fixtureClientNodePort, "")
		Expect(later.Annotations[dataWipedAnnotation]).To(Equal("true"))
	})

	Context("the etcd-version init container (#44)", func() {
		initOf := func(pod *corev1.Pod) corev1.Container {
			Expect(pod.Spec.InitContainers).NotTo(BeEmpty())
			return pod.Spec.InitContainers[0]
		}

		It("runs first for founders and joiners, ahead of the data wipe", func() {
			for _, state := range []string{"new", "existing"} {
				pod := memberPod(fixtureMember(state), false, fixtureClientNodePort, "")
				init := initOf(pod)
				Expect(init.Name).To(Equal(etcdVersionContainer), "the stamp measures before the wipe decides")
				Expect(pod.Spec.InitContainers[1].Name).To(Equal("wipe-stale-data"))
			}
		})

		It("executes the operand binary and captures the version as its termination message", func() {
			m := fixtureMember("existing")
			init := initOf(memberPod(m, false, fixtureClientNodePort, ""))
			Expect(init.Image).To(Equal(m.Spec.Image), "the stamp measures the operand image itself")
			Expect(init.Command).To(Equal([]string{etcdbinary.ShBin, "-ec", etcdbinary.EtcdBin + " --version > /dev/termination-log"}))
			Expect(init.Command).To(Equal(etcdbinary.VersionCommand), "one definition of the measurement, in pkg/etcdbinary")
			Expect(string(init.TerminationMessagePolicy)).To(Equal("File"), "the message is the file the command writes")
			Expect(init.VolumeMounts).To(BeEmpty(), "measuring the binary needs no volume")
			Expect(init.Env).To(BeEmpty())
			Expect(init.Resources.Requests.Cpu().String()).To(Equal("10m"))
			Expect(init.Resources.Requests.Memory().String()).To(Equal("32Mi"))
		})
	})

	Context("with spec.effectiveConfig (#15)", func() {
		It("renders the legacy pod byte for byte without a config", func() {
			// The non-regression contract: a Member without an effective
			// configuration renders exactly what a Member created before
			// the field existed rendered — no tuning flag, the legacy
			// requests, no priority — so a member-operator upgrade drifts
			// nothing and podTemplateHash cannot move.
			pod := memberPod(fixtureMember("new"), true, fixtureClientNodePort, "")
			args := pod.Spec.Containers[0].Args
			for _, flag := range []string{
				"--quota-backend-bytes", "--snapshot-count", "--heartbeat-interval",
				"--election-timeout", "--log-level", "--metrics", "--tls-min-version", "--cipher-suites",
			} {
				Expect(args).NotTo(ContainElement(ContainSubstring(flag)),
					"a legacy member carries no tuning flag")
			}
			Expect(pod.Spec.Containers[0].Resources.Requests.Cpu().String()).To(Equal("100m"))
			Expect(pod.Spec.Containers[0].Resources.Requests.Memory().String()).To(Equal("256Mi"))
			Expect(pod.Spec.Containers[0].Resources.Limits).To(BeNil())
			Expect(pod.Spec.PriorityClassName).To(BeEmpty())
			Expect(pod.Spec.AutomountServiceAccountToken).To(BeNil(),
				"the legacy digest is pinned golden; a legacy render decides nothing about the token")
		})

		It("renders the production baseline for an empty config", func() {
			m := fixtureMember("new")
			m.Spec.EffectiveConfig = &memberv1alpha1.MemberEffectiveConfig{}
			pod := memberPod(m, true, fixtureClientNodePort, "")
			Expect(podArg(pod, "--quota-backend-bytes")).To(Equal("8589934592"))
			Expect(podArg(pod, "--snapshot-count")).To(Equal("10000"))
			Expect(podArg(pod, "--heartbeat-interval")).To(Equal("100"))
			Expect(podArg(pod, "--election-timeout")).To(Equal("1000"))
			Expect(podArg(pod, "--log-level")).To(Equal("info"))
			Expect(podArg(pod, "--metrics")).To(Equal("extensive"))
			Expect(podArg(pod, "--tls-min-version")).To(Equal("TLS1.2"))
			Expect(podArg(pod, "--cipher-suites")).To(BeEmpty(),
				"no suite list means the Go runtime's secure defaults")
			Expect(pod.Spec.Containers[0].Resources.Requests.Cpu().String()).To(Equal("300m"))
			Expect(pod.Spec.Containers[0].Resources.Requests.Memory().String()).To(Equal("600Mi"))
			Expect(pod.Spec.Containers[0].Resources.Limits).To(BeNil(),
				"no limits by default, the production baseline")
			Expect(pod.Spec.PriorityClassName).To(Equal("etcd-multicluster-member"))
			Expect(pod.Spec.AutomountServiceAccountToken).NotTo(BeNil())
			Expect(*pod.Spec.AutomountServiceAccountToken).To(BeFalse(),
				"the operand serves its own mTLS and needs no Kubernetes API credentials (#15 RM)")
		})

		It("renders configured tuning, limits, priority and ciphers", func() {
			m := fixtureMember("new")
			m.Spec.EffectiveConfig = &memberv1alpha1.MemberEffectiveConfig{
				BackendQuotaBytes:       4294967296,
				SnapshotCount:           5000,
				HeartbeatIntervalMillis: 250,
				ElectionTimeoutMillis:   5000,
				CPURequestMillis:        500,
				MemoryRequestBytes:      1073741824,
				CPULimitMillis:          1000,
				MemoryLimitBytes:        2147483648,
				PriorityClassName:       "site-etcd",
				LogLevel:                "Debug",
				MetricsLevel:            "Basic",
				TLSMinVersion:           "VersionTLS12",
				TLSCipherSuites: []string{
					"TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256",
					"TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256",
				},
			}
			pod := memberPod(m, true, fixtureClientNodePort, "")
			Expect(podArg(pod, "--quota-backend-bytes")).To(Equal("4294967296"))
			Expect(podArg(pod, "--snapshot-count")).To(Equal("5000"))
			Expect(podArg(pod, "--heartbeat-interval")).To(Equal("250"))
			Expect(podArg(pod, "--election-timeout")).To(Equal("5000"))
			Expect(podArg(pod, "--log-level")).To(Equal("debug"))
			Expect(podArg(pod, "--metrics")).To(Equal("basic"))
			Expect(podArg(pod, "--cipher-suites")).
				To(Equal("TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256"))
			res := pod.Spec.Containers[0].Resources
			Expect(res.Requests.Cpu().String()).To(Equal("500m"))
			Expect(res.Requests.Memory().String()).To(Equal("1Gi"))
			Expect(res.Limits.Cpu().String()).To(Equal("1"))
			Expect(res.Limits.Memory().String()).To(Equal("2Gi"))
			Expect(pod.Spec.PriorityClassName).To(Equal("site-etcd"))
		})

		It("renders TLS 1.3 with no suite list", func() {
			m := fixtureMember("new")
			m.Spec.EffectiveConfig = &memberv1alpha1.MemberEffectiveConfig{TLSMinVersion: "VersionTLS13"}
			pod := memberPod(m, true, fixtureClientNodePort, "")
			Expect(podArg(pod, "--tls-min-version")).To(Equal("TLS1.3"))
			Expect(podArg(pod, "--cipher-suites")).To(BeEmpty(),
				"every measured binary rejects a suite list under a TLS 1.3 minimum")
		})

		It("applies the config on a restoring member, ahead of etcd's start", func() {
			// The restore path launches etcd through the same gate and the
			// same container args (#6, #15): the tuning is in force from
			// the first start on restored data.
			m := fixtureRestoreMember()
			m.Spec.EffectiveConfig = &memberv1alpha1.MemberEffectiveConfig{}
			pod := memberPod(m, true, fixtureClientNodePort, "")
			Expect(podArg(pod, "--quota-backend-bytes")).To(Equal("8589934592"))
			Expect(pod.Spec.Containers[0].Resources.Requests.Cpu().String()).To(Equal("300m"))
		})

		It("drifts the pod template hash, so the config rolls out through replacement", func() {
			plain := memberPod(fixtureMember("new"), true, fixtureClientNodePort, "")
			configured := fixtureMember("new")
			configured.Spec.EffectiveConfig = &memberv1alpha1.MemberEffectiveConfig{}
			Expect(podTemplateHash(memberPod(configured, true, fixtureClientNodePort, ""))).
				NotTo(Equal(podTemplateHash(plain)))
		})

		It("sets no securityContext with a config either, so restricted-v2 still admits", func() {
			m := fixturePVCBackedMember("new")
			m.Spec.EffectiveConfig = &memberv1alpha1.MemberEffectiveConfig{}
			pod := memberPod(m, false, fixtureClientNodePort, "")
			Expect(pod.Spec.SecurityContext).To(BeNil())
			for _, c := range append(append([]corev1.Container{}, pod.Spec.InitContainers...), pod.Spec.Containers...) {
				Expect(c.SecurityContext).To(BeNil())
			}
		})
	})

	Context("podTemplateHash excludes init containers (#48)", func() {
		It("does not drift a pod whose only difference is an init container", func() {
			// The #48 shape: an operator upgrade that changes (or adds)
			// init containers — the etcd-version stamp, the data wipe —
			// restarts nothing, because none of it shapes the running
			// etcd process.
			pod := memberPod(fixtureMember("existing"), true, fixtureClientNodePort, "")
			Expect(pod.Annotations).NotTo(BeNil())
			tampered := pod.DeepCopy()
			tampered.Spec.InitContainers = append(tampered.Spec.InitContainers,
				corev1.Container{Name: "some-future-orchestration", Image: "img"})
			tampered.Spec.InitContainers[0].Command = []string{etcdbinary.ShBin, "-ec", "true"}
			Expect(podTemplateHash(tampered)).To(Equal(podTemplateHash(pod)))
		})

		It("drifts a pod whose etcd container changed", func() {
			pod := memberPod(fixtureMember("existing"), true, fixtureClientNodePort, "")
			tampered := pod.DeepCopy()
			tampered.Spec.Containers[0].Image = "quay.io/openshift/origin-etcd@sha256:0000000000000000000000000000000000000000000000000000000000000000"
			Expect(podTemplateHash(tampered)).NotTo(Equal(podTemplateHash(pod)))
		})
	})

	Context("podTemplateDriftReason names the drifted area (#48)", func() {
		It("names the etcd container when the image changed", func() {
			desired := memberPod(fixtureMember("new"), true, fixtureClientNodePort, "")
			drifted := desired.DeepCopy()
			drifted.Spec.Containers[0].Image = "quay.io/openshift/origin-etcd@sha256:0000000000000000000000000000000000000000000000000000000000000000"
			Expect(podTemplateDriftReason(drifted, desired)).To(Equal("EtcdContainerChanged"))
		})

		It("names the volumes when a secret reference changed", func() {
			desired := memberPod(fixtureMember("new"), true, fixtureClientNodePort, "")
			drifted := desired.DeepCopy()
			drifted.Spec.Volumes[0].Secret.SecretName = "rotated-ca"
			Expect(podTemplateDriftReason(drifted, desired)).To(Equal("VolumesChanged"))
		})

		It("falls back to the pod spec for anything else", func() {
			desired := memberPod(fixtureMember("new"), true, fixtureClientNodePort, "")
			drifted := desired.DeepCopy()
			drifted.Spec.DNSPolicy = corev1.DNSNone
			Expect(podTemplateDriftReason(drifted, desired)).To(Equal("PodSpecChanged"))
		})

		It("is not confused by API-server defaulting on the live pod", func() {
			// A live pod carries defaults the rendered spec does not set
			// (termination message path, probe thresholds, configMap
			// defaultMode). They are not drift: a hash mismatch whose
			// rendered fields all agree — a hash stored by an older
			// render — must not blame the etcd container.
			desired := memberPod(fixtureMember("new"), true, fixtureClientNodePort, "")
			live := desired.DeepCopy()
			c := &live.Spec.Containers[0]
			c.TerminationMessagePath = "/dev/termination-log"
			c.ImagePullPolicy = corev1.PullIfNotPresent
			c.ReadinessProbe.SuccessThreshold = 1
			c.ReadinessProbe.FailureThreshold = 3
			live.Spec.Volumes[2].ConfigMap.DefaultMode = new(int32)
			Expect(podTemplateDriftReason(live, desired)).To(Equal("PodSpecChanged"))
		})
	})

	It("keeps the rendered spec hash independent of the wipe decision", func() {
		// The annotation carries the one-shot state; the spec (and so
		// podTemplateHash) must not, or every join would drift-recreate
		// its pod and node reboots could re-wipe a live member.
		wipe := memberPod(fixtureMember("existing"), false, fixtureClientNodePort, "")
		keep := memberPod(fixtureMember("existing"), true, fixtureClientNodePort, "")
		Expect(podTemplateHash(wipe)).To(Equal(podTemplateHash(keep)))
	})

	It("defaults the hostPath under /var/lib/kubelet when dataDir is omitted", func() {
		pod := memberPod(fixtureMember("new"), true, fixtureClientNodePort, "")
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
		pod := memberPod(m, true, fixtureClientNodePort, "")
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
			pod := memberPod(m, true, fixtureClientNodePort, "")
			Expect(pod.Spec.Containers[0].Args).NotTo(ContainElement(ContainSubstring("skip-client-san")))
			Expect(pod.Spec.Containers[0].Command).NotTo(ContainElement(ContainSubstring("skip-client-san")))
			Expect(podArg(pod, "--peer-client-cert-auth")).To(Equal("true"))
		}
	})

	It("keeps the hostPath data volume and the hostname pin without templates", func() {
		// Regression guard: the hostPath default is untouched by the PVC
		// path — a member is one backing or the other, never both.
		pod := memberPod(fixtureMember("new"), true, fixtureClientNodePort, "")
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

		pod := memberPod(m, true, fixtureClientNodePort, "")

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

	It("keeps the data wipe on the in-pod data path under a PVC backing", func() {
		// B3: the wipe init container operates on memberData, which the
		// claim is mounted at — identical behavior under either backing.
		m := fixturePVCBackedMember("existing")
		pod := memberPod(m, false, fixtureClientNodePort, "")
		Expect(pod.Spec.InitContainers).To(HaveLen(2))
		wipe := pod.Spec.InitContainers[1]
		Expect(wipe.VolumeMounts).To(ContainElement(corev1.VolumeMount{Name: dataClaimName, MountPath: memberData}))
		Expect(wipe.Env).To(ContainElement(corev1.EnvVar{Name: "MEMBER_DATA_DIR", Value: memberData}))
	})

	It("renders a stable and backing-specific spec hash", func() {
		pvcHash := podTemplateHash(memberPod(fixturePVCBackedMember("new"), true, fixtureClientNodePort, ""))
		hostHash := podTemplateHash(memberPod(fixtureMember("new"), true, fixtureClientNodePort, ""))
		Expect(pvcHash).NotTo(BeEmpty())
		Expect(pvcHash).NotTo(Equal(hostHash), "the backing is part of the rendered spec")
		Expect(podTemplateHash(memberPod(fixturePVCBackedMember("new"), true, fixtureClientNodePort, ""))).
			To(Equal(pvcHash), "rendering must be deterministic")
	})

	Context("with spec.zone (#8)", func() {
		const zone = "us-east-2b"

		It("constrains a PVC-backed member to the zone and does not pin a node", func() {
			m := fixturePVCBackedMember("new")
			m.Spec.Zone = zone
			pod := memberPod(m, true, fixtureClientNodePort, "")
			Expect(pod.Spec.NodeSelector).To(Equal(map[string]string{"topology.kubernetes.io/zone": zone}))
			Expect(pod.Spec.NodeSelector).NotTo(HaveKey("kubernetes.io/hostname"))
		})

		It("renders a PVC-backed member without a zone exactly as before", func() {
			m := fixturePVCBackedMember("new")
			unzoned := memberPod(m, true, fixtureClientNodePort, "")
			Expect(unzoned.Spec.NodeSelector).To(BeNil(), "no zone, no selector: the pre-#8 render")
			m.Spec.Zone = zone
			zoned := memberPod(m, true, fixtureClientNodePort, "")
			Expect(podTemplateHash(zoned)).NotTo(Equal(podTemplateHash(unzoned)),
				"the zone is part of the rendered spec; it rolls out through replacement")
		})

		It("adds the zone next to the hostname pin on a hostPath member", func() {
			m := fixtureMember("new")
			m.Spec.Zone = zone
			pod := memberPod(m, true, fixtureClientNodePort, "")
			Expect(pod.Spec.NodeSelector).To(Equal(map[string]string{
				"kubernetes.io/hostname":      m.Spec.Advertisement.NodeName,
				"topology.kubernetes.io/zone": zone,
			}))
		})

		It("pins a hostPath member by hostname alone without a zone", func() {
			m := fixtureMember("new")
			pod := memberPod(m, true, fixtureClientNodePort, "")
			Expect(pod.Spec.NodeSelector).To(Equal(map[string]string{"kubernetes.io/hostname": m.Spec.Advertisement.NodeName}))
		})
	})

	It("runs on ordinary workers: no control-plane toleration", func() {
		pod := memberPod(fixtureMember("new"), true, fixtureClientNodePort, "")
		Expect(pod.Spec.Tolerations).To(BeEmpty())
	})
})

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
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"

	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/pkg/etcdbinary"
)

const (
	gateArgv0     = "etcd-gate"
	stateExisting = "existing"
)

var _ = Describe("member pod before and after address adoption (ADR-0036)", func() {
	unadopted := func() *corev1.Pod {
		m := fixtureMember("new")
		m.Spec.Advertisement, m.Spec.InitialCluster = memberv1alpha1.MemberAdvertisement{}, nil
		return memberPod(m, false, fixtureClientNodePort)
	}

	It("renders an unpinned hostPath pod before adoption and a required pin after", func() {
		Expect(unadopted().Spec.NodeSelector).To(BeEmpty(), "no node is known to pin to")
		adopted := memberPod(fixtureMember("new"), false, fixtureClientNodePort)
		Expect(adopted.Spec.NodeSelector).To(HaveKeyWithValue("kubernetes.io/hostname", "dp2-worker"),
			"a hostPath member's data lives on the adopted node")
		Expect(adopted.Spec.Affinity.NodeAffinity).To(BeNil(), "a hostPath pin is required, never preferred")
	})

	It("renders no node preference for a PVC member before adoption and only a preference after", func() {
		m := fixturePVCBackedMember("new")
		m.Spec.Advertisement, m.Spec.InitialCluster = memberv1alpha1.MemberAdvertisement{}, nil
		before := memberPod(m, false, fixtureClientNodePort)
		Expect(before.Spec.NodeSelector).To(BeEmpty())
		Expect(before.Spec.Affinity.NodeAffinity).To(BeNil())

		after := memberPod(fixturePVCBackedMember("new"), false, fixtureClientNodePort)
		Expect(after.Spec.NodeSelector).To(BeEmpty(), "never a required pin for a PVC member")
		terms := after.Spec.Affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution
		Expect(terms).To(HaveLen(1))
		Expect(terms[0].Preference.MatchExpressions[0].Values).To(ConsistOf("dp2-worker"))
	})

	It("keeps the rendered hash identical across adoption and re-advertise", func() {
		// The pod that existed before adoption is already on the adopted node,
		// and a moved member's new pod is created with the new node: neither
		// may make the controller delete a pod for a change it cannot apply.
		before := podTemplateHash(unadopted())
		adopted := fixtureMember("new")
		Expect(podTemplateHash(memberPod(adopted, false, fixtureClientNodePort))).To(Equal(before))
		adopted.Spec.Advertisement = memberv1alpha1.MemberAdvertisement{NodeName: "dp2-worker-b", Address: "10.89.0.50"}
		Expect(podTemplateHash(memberPod(adopted, false, fixtureClientNodePort))).To(Equal(before))

		pvc := fixturePVCBackedMember("new")
		pvcBefore := podTemplateHash(memberPod(pvc, false, fixtureClientNodePort))
		pvc.Spec.Advertisement = memberv1alpha1.MemberAdvertisement{NodeName: "dp2-worker-b", Address: "10.89.0.50"}
		Expect(podTemplateHash(memberPod(pvc, false, fixtureClientNodePort))).To(Equal(pvcBefore))
	})

	It("still drifts the hash when the zone changes", func() {
		m := fixtureMember("new")
		a := podTemplateHash(memberPod(m, false, fixtureClientNodePort))
		m.Spec.Zone = "us-east-2c"
		Expect(podTemplateHash(memberPod(m, false, fixtureClientNodePort))).NotTo(Equal(a))
	})

	It("renders a soft anti-affinity on the member label, hostname topology, across namespaces", func() {
		pod := memberPod(fixtureMember("new"), false, fixtureClientNodePort)
		prefs := pod.Spec.Affinity.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution
		Expect(prefs).To(HaveLen(1))
		Expect(pod.Spec.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution).To(BeEmpty(),
			"a hard per-node cap is not enforceable without node selection by control")
		term := prefs[0].PodAffinityTerm
		Expect(term.TopologyKey).To(Equal("kubernetes.io/hostname"))
		Expect(term.LabelSelector.MatchExpressions[0].Key).To(Equal(labelMember))
		Expect(term.NamespaceSelector).NotTo(BeNil(), "members of every quorum count")
	})

	It("takes the node IP the gate compares from the downward API", func() {
		var env *corev1.EnvVar
		pod := unadopted()
		for i := range pod.Spec.Containers[0].Env {
			if pod.Spec.Containers[0].Env[i].Name == "NODE_IP" {
				env = &pod.Spec.Containers[0].Env[i]
			}
		}
		Expect(env).NotTo(BeNil())
		Expect(env.ValueFrom.FieldRef.FieldPath).To(Equal("status.hostIP"))
		Expect(pod.Spec.Containers[0].Command[2]).To(ContainSubstring(`"$want" != "$NODE_IP"`))
	})

	It("carries no member address in the pod spec", func() {
		a := memberPod(fixtureMember("new"), false, fixtureClientNodePort)
		for _, arg := range append(append([]string{}, a.Spec.Containers[0].Args...), a.Spec.Containers[0].Command...) {
			Expect(arg).NotTo(ContainSubstring(fixtureAddress))
		}
	})

	Context("the gate script", func() {
		// The script is run for real with the paths pointed at a temp dir and
		// etcd replaced by a stub that records its arguments.
		var dir, out string

		run := func(nodeIP string, wait time.Duration) (stdout string, exited bool) {
			script := strings.ReplaceAll(gateScript, bootstrapDir, filepath.Join(dir, "bootstrap"))
			script = strings.ReplaceAll(script, etcdbinary.EtcdBin, filepath.Join(dir, etcdContainer))
			ctx, cancel := context.WithTimeout(context.Background(), wait)
			defer cancel()
			cmd := exec.CommandContext(ctx, "sh", "-c", script, gateArgv0, "--name=m1", "--data-dir=/d")
			cmd.Env = append(os.Environ(), "NODE_IP="+nodeIP)
			var buf bytes.Buffer
			cmd.Stdout, cmd.Stderr = &buf, &buf
			err := cmd.Run()
			return buf.String(), ctx.Err() == nil && err == nil
		}
		write := func(name, content string) {
			Expect(os.WriteFile(filepath.Join(dir, "bootstrap", name), []byte(content), 0o600)).To(Succeed())
		}

		BeforeEach(func() {
			dir = GinkgoT().TempDir()
			Expect(os.Mkdir(filepath.Join(dir, "bootstrap"), 0o700)).To(Succeed())
			out = filepath.Join(dir, "args")
			stub := "#!/bin/sh\nprintf '%s\\n' \"$@\" > " + out + "\n"
			Expect(os.WriteFile(filepath.Join(dir, etcdContainer), []byte(stub), 0o700)).To(Succeed())
		})

		It("waits while the address has not been adopted", func() {
			write("address", "")
			write("flags", "")
			got, exited := run("10.0.0.1", 1500*time.Millisecond)
			Expect(exited).To(BeFalse(), "etcd must not start without a bootstrap configuration")
			Expect(got).To(ContainSubstring("has not been adopted yet"))
			Expect(out).NotTo(BeAnExistingFile())
		})

		It("waits, without starting, while the adopted address is not the node IP", func() {
			write("address", "10.0.0.1")
			write("flags", "--advertise-client-urls=https://10.0.0.1:31000\n")
			got, exited := run("10.0.0.99", 1500*time.Millisecond)
			Expect(exited).To(BeFalse())
			Expect(got).To(ContainSubstring("10.0.0.1 is not this node's IP 10.0.0.99: waiting for re-adoption"))
			Expect(out).NotTo(BeAnExistingFile())
		})

		It("starts etcd with the static flags then the file's flags once the address is the node IP", func() {
			write("address", "10.0.0.1")
			write("flags", "--advertise-client-urls=https://10.0.0.1:31000\n--initial-cluster=a=https://10.0.0.1:31001,b=https://10.0.0.2:31001\n")
			_, exited := run("10.0.0.1", 5*time.Second)
			Expect(exited).To(BeTrue())
			args, err := os.ReadFile(out)
			Expect(err).NotTo(HaveOccurred())
			Expect(string(args)).To(Equal("--name=m1\n--data-dir=/d\n" +
				"--advertise-client-urls=https://10.0.0.1:31000\n" +
				"--initial-cluster=a=https://10.0.0.1:31001,b=https://10.0.0.2:31001\n"))
		})
	})
})

var _ = Describe("join wipe of an initialised member (ADR-0036)", func() {
	// The init container's script is run for real against a temp data dir.
	const memberUID = "uid-1"

	var dir string

	wipeWithReplacedFrom := func(wiped, uid, replacedFrom string) string {
		init := joinWipeInitContainers("img", stateExisting)[0]
		script := strings.ReplaceAll(init.Command[2], "${MEMBER_DATA_DIR}", dir)
		cmd := exec.Command("sh", "-ec", script)
		cmd.Env = append(os.Environ(),
			"MEMBER_DATA_WIPED="+wiped, "MEMBER_UID="+uid, "MEMBER_REPLACED_FROM="+replacedFrom)
		out, err := cmd.CombinedOutput()
		Expect(err).NotTo(HaveOccurred(), string(out))
		return string(out)
	}
	wipe := func(wiped, uid string) string {
		return wipeWithReplacedFrom(wiped, uid, "")
	}
	seed := func() {
		Expect(os.MkdirAll(filepath.Join(dir, "member", "snap"), 0o700)).To(Succeed())
		Expect(os.WriteFile(filepath.Join(dir, "member", "snap", "db"), []byte("x"), 0o600)).To(Succeed())
	}

	BeforeEach(func() { dir = GinkgoT().TempDir() })

	It("wipes stale data on the first pod of a Member and marks the dir", func() {
		seed()
		Expect(wipe("false", memberUID)).To(ContainSubstring("wiped stale member data"))
		Expect(filepath.Join(dir, "member")).NotTo(BeADirectory())
		marker, err := os.ReadFile(filepath.Join(dir, wipeMarker))
		Expect(err).NotTo(HaveOccurred())
		Expect(string(marker)).To(Equal(memberUID))
	})

	It("keeps the data when the same first pod's init container runs again after a node reboot", func() {
		wipe("false", memberUID)
		seed() // etcd initialised the member after the wipe
		Expect(wipe("false", memberUID)).To(ContainSubstring("keeping"))
		Expect(filepath.Join(dir, "member", "snap", "db")).To(BeARegularFile())
	})

	It("keeps the data of a later pod and marks a member that predates the marker", func() {
		seed()
		Expect(wipe("true", memberUID)).To(ContainSubstring("keeping"))
		Expect(filepath.Join(dir, "member", "snap", "db")).To(BeARegularFile())
		Expect(filepath.Join(dir, wipeMarker)).To(BeARegularFile())
		Expect(wipe("false", memberUID)).To(ContainSubstring("keeping"), "marked now, so a reboot of that pod keeps it too")
	})

	It("wipes data marked by another membership of the same name", func() {
		wipe("false", "uid-old")
		seed()
		Expect(wipe("false", memberUID)).To(ContainSubstring("wiped stale member data"))
		Expect(filepath.Join(dir, "member")).NotTo(BeADirectory())
	})

	It("keeps the retained data of the Member this one replaced (#42, ND1/ND2)", func() {
		wipe("false", "uid-predecessor") // the predecessor initialised the dir and marked it
		seed()
		Expect(wipeWithReplacedFrom("false", memberUID, "uid-predecessor")).To(ContainSubstring("keeping"))
		Expect(filepath.Join(dir, "member", "snap", "db")).To(BeARegularFile())
		marker, err := os.ReadFile(filepath.Join(dir, wipeMarker))
		Expect(err).NotTo(HaveOccurred())
		Expect(string(marker)).To(Equal(memberUID), "the successor marks the data as its own")
	})

	It("wipes data the replaced-from UID does not name", func() {
		wipe("false", "uid-someone-else")
		seed()
		Expect(wipeWithReplacedFrom("false", memberUID, "uid-predecessor")).To(ContainSubstring("wiped stale member data"))
		Expect(filepath.Join(dir, "member")).NotTo(BeADirectory())
	})

	It("hands the UID to the init container through the downward API", func() {
		init := joinWipeInitContainers("img", stateExisting)[0]
		var env *corev1.EnvVar
		for i := range init.Env {
			if init.Env[i].Name == "MEMBER_UID" {
				env = &init.Env[i]
			}
		}
		Expect(env).NotTo(BeNil())
		Expect(env.ValueFrom.FieldRef.FieldPath).To(ContainSubstring(memberUIDAnnotation))
		pod := memberPod(fixtureMember(stateExisting), false, fixtureClientNodePort)
		Expect(pod.Annotations[memberUIDAnnotation]).To(Equal("uid-cluster1-dp2"))
	})

	It("stamps the replaced-from UID on the pod for the wipe to read (#42)", func() {
		m := fixtureMember(stateExisting)
		m.Annotations = map[string]string{memberv1alpha1.AnnotationReplacedFrom: "uid-predecessor"}
		pod := memberPod(m, false, fixtureClientNodePort)
		Expect(pod.Annotations[memberv1alpha1.AnnotationReplacedFrom]).To(Equal("uid-predecessor"))

		plain := memberPod(fixtureMember(stateExisting), false, fixtureClientNodePort)
		Expect(plain.Annotations).NotTo(HaveKey(memberv1alpha1.AnnotationReplacedFrom), "a member that replaced nothing carries no replaced-from UID")
	})
})

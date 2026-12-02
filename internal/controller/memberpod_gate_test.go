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
	"fmt"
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
		return memberPod(m, false, fixtureClientNodePort, "")
	}

	It("renders an unpinned hostPath pod before adoption and a required pin after", func() {
		Expect(unadopted().Spec.NodeSelector).To(BeEmpty(), "no node is known to pin to")
		adopted := memberPod(fixtureMember("new"), false, fixtureClientNodePort, "")
		Expect(adopted.Spec.NodeSelector).To(HaveKeyWithValue("kubernetes.io/hostname", "dp2-worker"),
			"a hostPath member's data lives on the adopted node")
		Expect(adopted.Spec.Affinity.NodeAffinity).To(BeNil(), "a hostPath pin is required, never preferred")
	})

	It("renders no node preference for a PVC member before adoption and only a preference after", func() {
		m := fixturePVCBackedMember("new")
		m.Spec.Advertisement, m.Spec.InitialCluster = memberv1alpha1.MemberAdvertisement{}, nil
		before := memberPod(m, false, fixtureClientNodePort, "")
		Expect(before.Spec.NodeSelector).To(BeEmpty())
		Expect(before.Spec.Affinity.NodeAffinity).To(BeNil())

		after := memberPod(fixturePVCBackedMember("new"), false, fixtureClientNodePort, "")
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
		Expect(podTemplateHash(memberPod(adopted, false, fixtureClientNodePort, ""))).To(Equal(before))
		adopted.Spec.Advertisement = memberv1alpha1.MemberAdvertisement{NodeName: "dp2-worker-b", Address: "10.89.0.50"}
		Expect(podTemplateHash(memberPod(adopted, false, fixtureClientNodePort, ""))).To(Equal(before))

		pvc := fixturePVCBackedMember("new")
		pvcBefore := podTemplateHash(memberPod(pvc, false, fixtureClientNodePort, ""))
		pvc.Spec.Advertisement = memberv1alpha1.MemberAdvertisement{NodeName: "dp2-worker-b", Address: "10.89.0.50"}
		Expect(podTemplateHash(memberPod(pvc, false, fixtureClientNodePort, ""))).To(Equal(pvcBefore))
	})

	It("still drifts the hash when the zone changes", func() {
		m := fixtureMember("new")
		a := podTemplateHash(memberPod(m, false, fixtureClientNodePort, ""))
		m.Spec.Zone = "us-east-2c"
		Expect(podTemplateHash(memberPod(m, false, fixtureClientNodePort, ""))).NotTo(Equal(a))
	})

	It("renders a soft anti-affinity on the member label, hostname topology, across namespaces", func() {
		pod := memberPod(fixtureMember("new"), false, fixtureClientNodePort, "")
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
		a := memberPod(fixtureMember("new"), false, fixtureClientNodePort, "")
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

var _ = Describe("member data wipe (#16, #4, #42, #56)", func() {
	// The init container's script is run for real, under sh -ec exactly as
	// the pod runs it, against a temp data dir.
	const memberUID = "uid-1"

	var dir string

	// run executes the wipe as a pod's first (laterPod false) or later
	// (laterPod true) pod would, with the container's own shell flags.
	run := func(laterPod bool, replacedFrom string) string {
		init := dataWipeInitContainer("img")
		Expect(init.Command[0]).To(Equal(etcdbinary.ShBin))
		cmd := exec.Command("sh", init.Command[1], init.Command[2])
		cmd.Env = append(os.Environ(), "MEMBER_DATA_DIR="+dir, fmt.Sprintf("MEMBER_DATA_WIPED=%t", laterPod),
			"MEMBER_UID="+memberUID, "MEMBER_REPLACED_FROM="+replacedFrom)
		out, err := cmd.CombinedOutput()
		Expect(err).NotTo(HaveOccurred(), string(out))
		return string(out)
	}
	seedMember := func() {
		Expect(os.MkdirAll(filepath.Join(dir, "member", "snap"), 0o700)).To(Succeed())
		Expect(os.WriteFile(filepath.Join(dir, "member", "snap", "db"), []byte("x"), 0o600)).To(Succeed())
	}
	mark := func(uid string) {
		Expect(os.WriteFile(filepath.Join(dir, wipeMarker), []byte(uid), 0o600)).To(Succeed())
	}
	marker := func() string {
		b, err := os.ReadFile(filepath.Join(dir, wipeMarker))
		Expect(err).NotTo(HaveOccurred(), "every run leaves the marker")
		return string(b)
	}

	BeforeEach(func() { dir = GinkgoT().TempDir() })

	type row struct {
		marker       string // "" leaves no marker file
		seed         bool   // an etcd member directory is present
		laterPod     bool   // the data-wiped annotation is "true"
		replacedFrom string
		keep         bool
	}
	DescribeTable("keeps only data that is this member's, and always marks it",
		func(r row) {
			if r.seed {
				seedMember()
			}
			if r.marker != "" {
				mark(r.marker)
			}
			out := run(r.laterPod, r.replacedFrom)
			if r.keep {
				Expect(out).To(ContainSubstring("keeping"))
				if r.seed {
					Expect(filepath.Join(dir, "member", "snap", "db")).To(BeARegularFile())
				}
			} else {
				Expect(out).To(ContainSubstring("wiped stale member data"))
				Expect(filepath.Join(dir, "member")).NotTo(BeAnExistingFile())
				entries, err := os.ReadDir(dir)
				Expect(err).NotTo(HaveOccurred())
				Expect(entries).To(HaveLen(1), "only the fresh marker survives a wipe")
			}
			Expect(marker()).To(Equal(memberUID))
		},
		Entry("1: a brand-new empty dir on a first pod is marked",
			row{}),
		Entry("2a: stale data marked by another membership is wiped",
			row{marker: "uid-old", seed: true}),
		Entry("2b: stale unmarked data under a founder's first pod is wiped (#4)",
			row{seed: true}),
		Entry("3: the same first pod re-run after a node reboot keeps its data",
			row{marker: memberUID, seed: true, keep: true}),
		Entry("4: a later pod keeps the data and marks a member that predates the marker",
			row{seed: true, laterPod: true, keep: true}),
		Entry("5: an in-place successor keeps the data its predecessor marked (#42)",
			row{marker: fixturePredecessorUID, seed: true, replacedFrom: fixturePredecessorUID, keep: true}),
		Entry("6: a replaced founder whose data predates the marker keeps it",
			row{seed: true, replacedFrom: fixturePredecessorUID, keep: true}),
		Entry("7: a replaced-from UID that does not name the data wipes it",
			row{marker: "uid-someone-else", seed: true, replacedFrom: fixturePredecessorUID}),
		Entry("8: an empty dir with a replaced-from UID is marked",
			row{replacedFrom: fixturePredecessorUID}),
	)

	It("wipes unmarked stale files that are not an etcd member dir even with a replaced-from UID", func() {
		Expect(os.WriteFile(filepath.Join(dir, "stray"), []byte("x"), 0o600)).To(Succeed())
		Expect(run(false, fixturePredecessorUID)).To(ContainSubstring("wiped stale member data"))
		Expect(filepath.Join(dir, "stray")).NotTo(BeAnExistingFile())
		Expect(marker()).To(Equal(memberUID))
	})

	It("keeps the data once marked, so a reboot of the first pod keeps it too", func() {
		run(false, "")
		seedMember() // etcd initialised the member after the wipe
		Expect(run(false, "")).To(ContainSubstring("keeping"))
		Expect(filepath.Join(dir, "member", "snap", "db")).To(BeARegularFile())
	})

	It("hands the UID, the wipe decision and the replaced-from UID over through the downward API", func() {
		init := dataWipeInitContainer("img")
		fieldPaths := map[string]string{}
		for _, e := range init.Env {
			if e.ValueFrom != nil {
				fieldPaths[e.Name] = e.ValueFrom.FieldRef.FieldPath
			}
		}
		Expect(fieldPaths).To(HaveKeyWithValue("MEMBER_UID", ContainSubstring(memberUIDAnnotation)))
		Expect(fieldPaths).To(HaveKeyWithValue("MEMBER_DATA_WIPED", ContainSubstring(dataWipedAnnotation)))
		Expect(fieldPaths).To(HaveKeyWithValue("MEMBER_REPLACED_FROM",
			ContainSubstring(memberv1alpha1.AnnotationReplacedFrom)))
		pod := memberPod(fixtureMember(stateExisting), false, fixtureClientNodePort, "")
		Expect(pod.Annotations[memberUIDAnnotation]).To(Equal("uid-cluster1-dp2"))
	})

	It("stamps the replaced-from UID on the pod for the wipe to read (#42)", func() {
		m := fixtureMember(stateExisting)
		m.Annotations = map[string]string{memberv1alpha1.AnnotationReplacedFrom: fixturePredecessorUID}
		pod := memberPod(m, false, fixtureClientNodePort, "")
		Expect(pod.Annotations[memberv1alpha1.AnnotationReplacedFrom]).To(Equal(fixturePredecessorUID))

		plain := memberPod(fixtureMember(stateExisting), false, fixtureClientNodePort, "")
		Expect(plain.Annotations).NotTo(HaveKey(memberv1alpha1.AnnotationReplacedFrom), "a member that replaced nothing carries no replaced-from UID")
	})

	It("falls back to the retained claim's UID when the Member carries no replaced-from (#56)", func() {
		pod := memberPod(fixturePVCBackedMember(stateExisting), false, fixtureClientNodePort, "uid-retained")
		Expect(pod.Annotations[memberv1alpha1.AnnotationReplacedFrom]).To(Equal("uid-retained"))
	})

	It("prefers the Member's own replaced-from over the retained claim's UID", func() {
		m := fixturePVCBackedMember(stateExisting)
		m.Annotations = map[string]string{memberv1alpha1.AnnotationReplacedFrom: fixturePredecessorUID}
		pod := memberPod(m, false, fixtureClientNodePort, "uid-retained")
		Expect(pod.Annotations[memberv1alpha1.AnnotationReplacedFrom]).To(Equal(fixturePredecessorUID))
	})

	It("keeps the pod template hash independent of the replaced-from UID", func() {
		m := fixturePVCBackedMember(stateExisting)
		Expect(podTemplateHash(memberPod(m, false, fixtureClientNodePort, "uid-retained"))).
			To(Equal(podTemplateHash(memberPod(m, false, fixtureClientNodePort, ""))))
	})
})

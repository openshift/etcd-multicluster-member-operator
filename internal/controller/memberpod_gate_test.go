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

	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-member-operator/pkg/etcdbinary"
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
	// runLineage also hands over the retained-data-of UID a rollback
	// successor carries (#15).
	runLineage := func(laterPod bool, replacedFrom, retainedDataOf string) string {
		init := dataWipeInitContainer("img", retainedDataOf != "")
		Expect(init.Command[0]).To(Equal(etcdbinary.ShBin))
		cmd := exec.Command("sh", init.Command[1], init.Command[2])
		cmd.Env = append(os.Environ(), "MEMBER_DATA_DIR="+dir, fmt.Sprintf("MEMBER_DATA_WIPED=%t", laterPod),
			"MEMBER_UID="+memberUID, "MEMBER_REPLACED_FROM="+replacedFrom, "MEMBER_RETAINED_DATA_OF="+retainedDataOf)
		out, err := cmd.CombinedOutput()
		Expect(err).NotTo(HaveOccurred(), string(out))
		return string(out)
	}
	run := func(laterPod bool, replacedFrom string) string { return runLineage(laterPod, replacedFrom, "") }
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
		marker         string // "" leaves no marker file
		seed           bool   // an etcd member directory is present
		laterPod       bool   // the data-wiped annotation is "true"
		replacedFrom   string
		retainedDataOf string // a rollback successor's second owner (#15)
		keep           bool
	}
	DescribeTable("keeps only data that is this member's, and always marks it",
		func(r row) {
			if r.seed {
				seedMember()
			}
			if r.marker != "" {
				mark(r.marker)
			}
			out := runLineage(r.laterPod, r.replacedFrom, r.retainedDataOf)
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
		Entry("9: a rollback successor keeps the data its never-scheduled predecessor never re-marked (#15)",
			row{marker: fixturePredecessorUID, seed: true, replacedFrom: fixtureFailedSuccessorUID,
				retainedDataOf: fixturePredecessorUID, keep: true}),
		Entry("10: a rollback successor keeps the data its failed predecessor did re-mark (#15)",
			row{marker: fixtureFailedSuccessorUID, seed: true, replacedFrom: fixtureFailedSuccessorUID,
				retainedDataOf: fixturePredecessorUID, keep: true}),
		Entry("11: a retained-data-of UID that does not name the data wipes it (#15)",
			row{marker: "uid-someone-else", seed: true, replacedFrom: fixtureFailedSuccessorUID,
				retainedDataOf: fixturePredecessorUID}),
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
		fieldPathsOf := func(c corev1.Container) map[string]string {
			fieldPaths := map[string]string{}
			for _, e := range c.Env {
				if e.ValueFrom != nil {
					fieldPaths[e.Name] = e.ValueFrom.FieldRef.FieldPath
				}
			}
			return fieldPaths
		}
		fieldPaths := fieldPathsOf(dataWipeInitContainer("img", false))
		Expect(fieldPaths).To(HaveKeyWithValue("MEMBER_UID", ContainSubstring(memberUIDAnnotation)))
		Expect(fieldPaths).To(HaveKeyWithValue("MEMBER_DATA_WIPED", ContainSubstring(dataWipedAnnotation)))
		Expect(fieldPaths).To(HaveKeyWithValue("MEMBER_REPLACED_FROM",
			ContainSubstring(memberv1alpha1.AnnotationReplacedFrom)))
		Expect(fieldPaths).NotTo(HaveKey("MEMBER_RETAINED_DATA_OF"), "a non-rollback Member's init container is unchanged (#15)")
		Expect(fieldPathsOf(dataWipeInitContainer("img", true))).To(
			HaveKeyWithValue("MEMBER_RETAINED_DATA_OF", ContainSubstring(annRetainedDataOf)))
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

	It("stamps a rollback successor's retained-data-of UID on the pod, and changes no drift hash (#15)", func() {
		m := fixtureMember(stateExisting)
		m.Annotations = map[string]string{
			memberv1alpha1.AnnotationReplacedFrom: fixtureFailedSuccessorUID,
			annRetainedDataOf:                     fixturePredecessorUID,
		}
		pod := memberPod(m, false, fixtureClientNodePort, "")
		Expect(pod.Annotations).To(HaveKeyWithValue(annRetainedDataOf, fixturePredecessorUID))
		Expect(pod.Annotations).To(HaveKeyWithValue(memberv1alpha1.AnnotationReplacedFrom, fixtureFailedSuccessorUID))

		plain := memberPod(fixtureMember(stateExisting), false, fixtureClientNodePort, "")
		Expect(plain.Annotations).NotTo(HaveKey(annRetainedDataOf), "only a rollback successor carries it")
		wipeEnv := func(p *corev1.Pod) []string {
			var names []string
			for _, c := range p.Spec.InitContainers {
				if c.Name == dataWipeContainer {
					for _, e := range c.Env {
						names = append(names, e.Name)
					}
				}
			}
			return names
		}
		Expect(wipeEnv(pod)).To(ContainElement("MEMBER_RETAINED_DATA_OF"), "the wipe reads it")
		Expect(wipeEnv(plain)).NotTo(ContainElement("MEMBER_RETAINED_DATA_OF"), "every other render is unchanged")
		Expect(podTemplateHash(pod)).To(Equal(podTemplateHash(plain)),
			"annotations and init containers are outside the drift hash: no standing pod restarts")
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

var _ = Describe("member pod snapshot restore gate (#6)", func() {
	const (
		restoreNodeIP = "10.0.0.1"
		// restoreURLBase is the snapshot object's URL. restoreURL adds the
		// SigV4 presign query string a real restore Secret carries —
		// credentials the gate's log lines must never show.
		restoreURLBase = "https://s3.example.com/cluster1/1700000000.db"
		restoreSig     = "sig-SECRET-value"
		restoreToken   = "tok-SECRET-value"
		restoreURL     = restoreURLBase + "?X-Amz-Signature=" + restoreSig + "&X-Amz-Security-Token=" + restoreToken
	)

	var (
		dir, binDir, dataDir, restorePath, snapshotPath string
		etcdOut, curlOut, toolOut                       string
	)

	// rewrite points the gate's every path at the temp tree. The
	// replacements are ordered: /usr/bin/etcd is a prefix of /usr/bin/etcdctl
	// and /usr/bin/etcdutl, so the longer paths must go first.
	rewrite := func() string {
		script := gateScript
		for _, r := range []struct{ old, repl string }{
			{etcdbinary.EtcdctlBin, filepath.Join(binDir, "etcdctl")},
			{etcdbinary.EtcdutlBin, filepath.Join(binDir, "etcdutl")},
			{etcdbinary.EtcdBin, filepath.Join(binDir, etcdContainer)},
			{etcdbinary.CurlBin, filepath.Join(binDir, "curl")},
			{bootstrapDir, filepath.Join(dir, "bootstrap")},
			{memberData, dataDir},
			{restoreDir, restorePath},
		} {
			script = strings.ReplaceAll(script, r.old, r.repl)
		}
		return script
	}

	command := func(ctx context.Context, extraEnv map[string]string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, "sh", "-c", rewrite(), gateArgv0, "--name=m1", "--data-dir="+dataDir)
		cmd.Env = append(os.Environ(), "NODE_IP="+restoreNodeIP, "FAKE_SNAPSHOT="+snapshotPath)
		for k, v := range extraEnv {
			cmd.Env = append(cmd.Env, k+"="+v)
		}
		return cmd
	}

	run := func(extraEnv map[string]string, wait time.Duration) (string, bool) {
		ctx, cancel := context.WithTimeout(context.Background(), wait)
		defer cancel()
		cmd := command(ctx, extraEnv)
		var buf bytes.Buffer
		cmd.Stdout, cmd.Stderr = &buf, &buf
		err := cmd.Run()
		return buf.String(), ctx.Err() == nil && err == nil
	}

	// fakeTool writes a stand-in for etcdutl or etcdctl: it records its
	// invocation and plays restore, creating the --data-dir it was given
	// with a member/snap/db inside — the directory the gate swaps into
	// place.
	fakeTool := func(bin string) {
		script := `#!/bin/sh
{
  printf 'argv0=%s ETCDCTL_API=%s\n' "$0" "${ETCDCTL_API:-}"
  printf '%s\n' "$@"
  printf 'invocation-end\n'
} >> ` + toolOut + `
datadir=""
for arg in "$@"; do
  case "$arg" in
    --data-dir=*) datadir="${arg#--data-dir=}" ;;
  esac
done
if [ -n "$datadir" ]; then
  mkdir -p "$datadir/member/snap"
  printf 'restored' > "$datadir/member/snap/db"
fi
`
		Expect(os.WriteFile(bin, []byte(script), 0o700)).To(Succeed())
	}

	// fakeCurl writes a stand-in for curl: it records the URL it was given
	// and copies the prepared snapshot (or an S3 error document) to the -o
	// target. FAKE_CURL_FAIL makes it fail like a network error.
	fakeCurl := func() {
		script := `#!/bin/sh
out=""
url=""
while [ $# -gt 0 ]; do
  case "$1" in
    -o) out="$2"; shift 2 ;;
    --retry|--retry-delay) shift 2 ;;
    -*) shift ;;
    *) url="$1"; shift ;;
  esac
done
printf '%s\n' "$url" >> ` + curlOut + `
if [ -n "$FAKE_CURL_FAIL" ]; then
  echo "curl: (7) Failed to connect" >&2
  exit 7
fi
cat "$FAKE_SNAPSHOT" > "$out"
`
		Expect(os.WriteFile(filepath.Join(binDir, "curl"), []byte(script), 0o700)).To(Succeed())
	}

	writeURL := func() {
		Expect(os.WriteFile(filepath.Join(restorePath, "url"), []byte(restoreURL), 0o600)).To(Succeed())
	}
	seedDatabase := func(content string) {
		Expect(os.MkdirAll(filepath.Join(dataDir, "member", "snap"), 0o700)).To(Succeed())
		Expect(os.WriteFile(filepath.Join(dataDir, "member", "snap", "db"), []byte(content), 0o600)).To(Succeed())
	}
	markerIs := func(uid string) {
		b, err := os.ReadFile(filepath.Join(dataDir, wipeMarker))
		Expect(err).NotTo(HaveOccurred(), "the wipe marker is never touched")
		Expect(string(b)).To(Equal(uid))
	}
	restoredDB := func() string {
		b, err := os.ReadFile(filepath.Join(dataDir, "member", "snap", "db"))
		Expect(err).NotTo(HaveOccurred())
		return string(b)
	}

	// noSecretsLeaked asserts the SigV4 presign query-string material
	// (X-Amz-Signature, X-Amz-Security-Token and their values) never
	// reaches the gate's stdout or stderr, on success or failure alike.
	noSecretsLeaked := func(out string) {
		Expect(out).NotTo(ContainSubstring(restoreSig))
		Expect(out).NotTo(ContainSubstring(restoreToken))
		Expect(out).NotTo(ContainSubstring("X-Amz-Signature"))
		Expect(out).NotTo(ContainSubstring("X-Amz-Security-Token"))
	}

	BeforeEach(func() {
		dir = GinkgoT().TempDir()
		binDir = filepath.Join(dir, "bin")
		dataDir = filepath.Join(dir, "data")
		restorePath = filepath.Join(dir, "restore")
		for _, d := range []string{binDir, dataDir, restorePath, filepath.Join(dir, "bootstrap")} {
			Expect(os.Mkdir(d, 0o700)).To(Succeed())
		}
		etcdOut = filepath.Join(dir, "etcd.args")
		curlOut = filepath.Join(dir, "curl.args")
		toolOut = filepath.Join(dir, "tool.args")
		snapshotPath = filepath.Join(dir, "snapshot.db")
		Expect(os.WriteFile(snapshotPath, []byte("fake-etcd-snapshot"), 0o600)).To(Succeed())
		// The data wipe has already run: the member UID marker is stamped.
		Expect(os.WriteFile(filepath.Join(dataDir, wipeMarker), []byte("uid-1"), 0o600)).To(Succeed())
		// The bootstrap ConfigMap of an adopted founding member, carrying
		// the restore scalars alongside the address-bearing flags.
		for name, content := range map[string]string{
			"address":               restoreNodeIP,
			"flags":                 "--advertise-client-urls=https://10.0.0.1:31000\n--initial-advertise-peer-urls=https://10.0.0.1:31001\n--initial-cluster-state=new\n",
			"member-name":           "m1",
			"peer-url":              "https://10.0.0.1:31001",
			"initial-cluster":       "m1=https://10.0.0.1:31001",
			"initial-cluster-token": "quorum",
		} {
			Expect(os.WriteFile(filepath.Join(dir, "bootstrap", name), []byte(content), 0o600)).To(Succeed())
		}
		// The etcd stub records the arguments the gate execs it with.
		stub := "#!/bin/sh\nprintf '%s\\n' \"$@\" > " + etcdOut + "\n"
		Expect(os.WriteFile(filepath.Join(binDir, etcdContainer), []byte(stub), 0o700)).To(Succeed())
		fakeCurl()
	})

	It("downloads, restores and swaps in the snapshot with etcdutl before starting etcd", func() {
		fakeTool(filepath.Join(binDir, "etcdutl"))
		writeURL()
		out, exited := run(map[string]string{restoreExpectedEnv: restoreExpectedTrue}, 10*time.Second)
		Expect(exited).To(BeTrue(), out)
		Expect(out).To(ContainSubstring("restored snapshot from "+restoreURLBase+" into "+dataDir),
			"the log names the object, query string stripped")
		noSecretsLeaked(out)

		calls, err := os.ReadFile(toolOut)
		Expect(err).NotTo(HaveOccurred())
		Expect(string(calls)).To(ContainSubstring("argv0=" + filepath.Join(binDir, "etcdutl") + " ETCDCTL_API=\n"))
		Expect(string(calls)).To(ContainSubstring("snapshot\nstatus\n"), "the snapshot is checked before it is restored")
		Expect(string(calls)).To(ContainSubstring("snapshot\nrestore\n"))
		Expect(string(calls)).To(ContainSubstring("--data-dir=" + dataDir + "/.restore-staging/data\n"))
		Expect(string(calls)).To(ContainSubstring("--name=m1\n"))
		Expect(string(calls)).To(ContainSubstring("--initial-advertise-peer-urls=https://10.0.0.1:31001\n"))
		Expect(string(calls)).To(ContainSubstring("--initial-cluster=m1=https://10.0.0.1:31001\n"))
		Expect(string(calls)).To(ContainSubstring("--initial-cluster-token=quorum\n"))
		Expect(string(calls)).To(ContainSubstring("--bump-revision=1000000000\n"))
		Expect(string(calls)).To(ContainSubstring("--mark-compacted\n"))

		urls, err := os.ReadFile(curlOut)
		Expect(err).NotTo(HaveOccurred())
		Expect(string(urls)).To(ContainSubstring(restoreURL),
			"curl still receives the full presigned URL; only the logs are redacted")

		etcdArgs, err := os.ReadFile(etcdOut)
		Expect(err).NotTo(HaveOccurred(), "etcd starts after the restore")
		Expect(string(etcdArgs)).To(ContainSubstring("--name=m1"))

		Expect(restoredDB()).To(Equal("restored"), "the restored member directory is swapped into the data dir")
		markerIs("uid-1")
		Expect(filepath.Join(dataDir, ".restore-staging")).NotTo(BeAnExistingFile(), "the staging directory is cleaned up")
	})

	It("falls back to etcdctl under ETCDCTL_API=3 when the image has no etcdutl", func() {
		fakeTool(filepath.Join(binDir, "etcdctl"))
		writeURL()
		out, exited := run(map[string]string{restoreExpectedEnv: restoreExpectedTrue}, 10*time.Second)
		Expect(exited).To(BeTrue(), out)
		Expect(restoredDB()).To(Equal("restored"))
		noSecretsLeaked(out)

		calls, err := os.ReadFile(toolOut)
		Expect(err).NotTo(HaveOccurred())
		Expect(string(calls)).To(ContainSubstring("argv0=" + filepath.Join(binDir, "etcdctl") + " ETCDCTL_API=3\n"))
		Expect(string(calls)).To(ContainSubstring("--bump-revision=1000000000\n"))
		Expect(string(calls)).To(ContainSubstring("--mark-compacted\n"))
	})

	It("fails closed on an S3 XML error document instead of restoring it", func() {
		fakeTool(filepath.Join(binDir, "etcdutl"))
		Expect(os.WriteFile(snapshotPath,
			[]byte(`<?xml version="1.0"?><Error><Code>AccessDenied</Code></Error>`), 0o600)).To(Succeed())
		writeURL()
		out, exited := run(map[string]string{restoreExpectedEnv: restoreExpectedTrue}, 10*time.Second)
		Expect(exited).To(BeFalse(), "the gate must not start etcd on a failed download")
		Expect(out).To(ContainSubstring("XML error document"))
		Expect(out).To(ContainSubstring("snapshot download from " + restoreURLBase))
		noSecretsLeaked(out)
		Expect(etcdOut).NotTo(BeAnExistingFile())
		Expect(toolOut).NotTo(BeAnExistingFile())
		Expect(filepath.Join(dataDir, "member")).NotTo(BeAnExistingFile(), "the data dir is not corrupted")
		Expect(filepath.Join(dataDir, ".restore-staging")).NotTo(BeAnExistingFile())
		markerIs("uid-1")
	})

	It("fails closed when the download itself fails", func() {
		fakeTool(filepath.Join(binDir, "etcdutl"))
		writeURL()
		out, exited := run(map[string]string{restoreExpectedEnv: restoreExpectedTrue, "FAKE_CURL_FAIL": "1"}, 10*time.Second)
		Expect(exited).To(BeFalse())
		Expect(out).To(ContainSubstring("snapshot download from " + restoreURLBase + " failed"))
		noSecretsLeaked(out)
		Expect(etcdOut).NotTo(BeAnExistingFile())
		Expect(filepath.Join(dataDir, ".restore-staging")).NotTo(BeAnExistingFile())
		markerIs("uid-1")
	})

	It("skips the restore once the member has a database, even with the Secret gone", func() {
		fakeTool(filepath.Join(binDir, "etcdutl"))
		seedDatabase("live")
		// No url file: the control operator deleted the Secret after the
		// restore succeeded. RESTORE_EXPECTED stays true for the member's
		// life; the database is what proves the restore already ran.
		out, exited := run(map[string]string{restoreExpectedEnv: restoreExpectedTrue}, 10*time.Second)
		Expect(exited).To(BeTrue(), out)
		Expect(out).NotTo(ContainSubstring("restored snapshot"))
		Expect(out).To(ContainSubstring("starting etcd on " + restoreNodeIP))
		Expect(toolOut).NotTo(BeAnExistingFile(), "no restore tool runs on a restart")
		Expect(restoredDB()).To(Equal("live"))
		markerIs("uid-1")
	})

	It("waits for the restore URL instead of booting an empty database", func() {
		fakeTool(filepath.Join(binDir, "etcdutl"))
		out, exited := run(map[string]string{restoreExpectedEnv: restoreExpectedTrue}, 1500*time.Millisecond)
		Expect(exited).To(BeFalse(), "etcd must not start while the restore Secret does not exist yet")
		Expect(out).To(ContainSubstring("waiting for restore snapshot secret URL"))
		Expect(etcdOut).NotTo(BeAnExistingFile())
		Expect(filepath.Join(dataDir, "member")).NotTo(BeAnExistingFile())
		markerIs("uid-1")
	})

	It("restores and starts etcd once the URL appears while it waits", func() {
		fakeTool(filepath.Join(binDir, "etcdutl"))
		cmd := command(context.Background(), map[string]string{restoreExpectedEnv: restoreExpectedTrue})
		var buf bytes.Buffer
		cmd.Stdout, cmd.Stderr = &buf, &buf
		Expect(cmd.Start()).To(Succeed())
		DeferCleanup(func() { _ = cmd.Process.Kill() })

		// The control operator creates the restore Secret mid-wait.
		time.Sleep(1 * time.Second)
		writeURL()
		Expect(cmd.Wait()).To(Succeed(), buf.String())

		Expect(buf.String()).To(ContainSubstring("waiting for restore snapshot secret URL"))
		Expect(buf.String()).To(ContainSubstring("restored snapshot from " + restoreURLBase))
		noSecretsLeaked(buf.String())
		Expect(restoredDB()).To(Equal("restored"))
		etcdArgs, err := os.ReadFile(etcdOut)
		Expect(err).NotTo(HaveOccurred())
		Expect(string(etcdArgs)).To(ContainSubstring("--name=m1"))
	})

	It("starts etcd directly without spec.restore, even with no URL file", func() {
		// A member that restores nothing has no restore volume, so no URL
		// file can exist; the gate must not wait on one.
		out, exited := run(nil, 10*time.Second)
		Expect(exited).To(BeTrue(), out)
		Expect(out).To(ContainSubstring("starting etcd on " + restoreNodeIP))
		Expect(out).NotTo(ContainSubstring("waiting for restore"))
	})
})

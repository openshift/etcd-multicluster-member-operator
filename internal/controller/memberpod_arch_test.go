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
	"slices"
	"strings"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

// archZone is the zone of the verified-architectures fixtures, and
// archPinnedNode the node their advertisement names: the node a hostPath
// fixture is pinned to and a PVC fixture prefers.
const (
	archZone       = "us-east-2b"
	archPinnedNode = "dp2-worker"
)

// termMatches evaluates one nodeSelectorTerm the way the scheduler does
// for the operators memberPod renders (In against the node's labels);
// anything else a future render might add fails closed here.
func termMatches(term corev1.NodeSelectorTerm, node map[string]string) bool {
	if len(term.MatchFields) != 0 {
		return false
	}
	for _, req := range term.MatchExpressions {
		if req.Operator != corev1.NodeSelectorOpIn {
			return false
		}
		if got, ok := node[req.Key]; !ok || !slices.Contains(req.Values, got) {
			return false
		}
	}
	return true
}

// nodeFits is the scheduler's binding predicate for a rendered pod
// against a node wearing the given labels: every nodeSelector entry must
// match (they are ANDed), and at least one OR-ed term of the required
// node affinity must match (an affinity without required terms binds
// freely). Preferred terms are deliberately ignored: they can attract a
// pod, never admit it — which is exactly what the rejection cases must
// hold. This evaluates the render against the labels; it is not an
// end-to-end scheduler witness.
func nodeFits(pod *corev1.Pod, node map[string]string) bool {
	for k, v := range pod.Spec.NodeSelector {
		if node[k] != v {
			return false
		}
	}
	if pod.Spec.Affinity == nil || pod.Spec.Affinity.NodeAffinity == nil {
		return true
	}
	required := pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
	if required == nil || len(required.NodeSelectorTerms) == 0 {
		return true
	}
	for _, term := range required.NodeSelectorTerms {
		if termMatches(term, node) {
			return true
		}
	}
	return false
}

var _ = Describe("memberPod verified architectures (#15)", func() {
	// archMember is an adopted, zoned hostPath member — pinned to
	// dp2-worker — whose image+arguments probe verified the given
	// architectures; archPVCMember is the same member on a data claim,
	// whose adopted node is only preferred.
	archMember := func(archs ...string) *memberv1alpha1.Member {
		m := fixtureMember(stateExisting)
		m.Spec.Zone = archZone
		m.Spec.VerifiedArchitectures = archs
		return m
	}
	archPVCMember := func(archs ...string) *memberv1alpha1.Member {
		m := fixturePVCBackedMember(stateExisting)
		m.Spec.Zone = archZone
		m.Spec.VerifiedArchitectures = archs
		return m
	}
	node := func(zone, os, arch string) map[string]string {
		return map[string]string{
			osLabel:       os,
			archLabel:     arch,
			zoneLabel:     zone,
			hostnameLabel: archPinnedNode,
		}
	}

	It("constrains a single architecture through the ANDed nodeSelector, next to the zone and the hostname pin", func() {
		pod := memberPod(archMember(memberv1alpha1.ArchAMD64), true, fixtureClientNodePort, "")
		Expect(pod.Spec.NodeSelector).To(Equal(map[string]string{
			hostnameLabel: archPinnedNode,
			osLabel:       "linux",
			archLabel:     "amd64",
			zoneLabel:     archZone,
		}), "the restriction is ANDed with the pin and the zone, never a replacement for them")
		Expect(pod.Spec.Affinity.NodeAffinity).To(BeNil(), "a single architecture needs no OR-ed term")
	})

	DescribeTable("scheduling decisions", func(m *memberv1alpha1.Member, labels map[string]string, fits bool, why string) {
		pod := memberPod(m, true, fixtureClientNodePort, "")
		Expect(nodeFits(pod, labels)).To(Equal(fits), why)
	},
		Entry("admits the chosen zone and architecture together",
			archMember(memberv1alpha1.ArchAMD64),
			node(archZone, "linux", "amd64"), true,
			"a node of the verified linux architecture in the member's zone admits the pod"),
		Entry("rejects the opposite architecture even when the hostname pin matches",
			archMember(memberv1alpha1.ArchAMD64),
			node(archZone, "linux", "arm64"), false,
			"the hostPath data lives on dp2-worker, but the node's architecture is not verified: the pin cannot admit it"),
		Entry("rejects the opposite architecture even when the PVC hostname preference matches",
			archPVCMember(memberv1alpha1.ArchAMD64),
			node(archZone, "linux", "arm64"), false,
			"a preferred term attracts a pod, it never admits it against a binding constraint"),
		Entry("rejects a non-linux node of the verified GOARCH",
			archMember(memberv1alpha1.ArchAMD64),
			node(archZone, "windows", "amd64"), false,
			"the probe verified linux/amd64: a windows node reports the same GOARCH label"),
		Entry("rejects the right architecture in the wrong zone",
			archMember(memberv1alpha1.ArchAMD64),
			node("us-east-2c", "linux", "amd64"), false,
			"the zone constraint stands unchanged under the restriction"),
		Entry("admits any architecture of a verified set",
			archMember(memberv1alpha1.ArchAMD64, memberv1alpha1.ArchARM64),
			node(archZone, "linux", "arm64"), true,
			"the set's one required term admits any listed architecture"),
		Entry("rejects an architecture outside the verified set",
			archMember(memberv1alpha1.ArchAMD64, memberv1alpha1.ArchARM64),
			node(archZone, "linux", memberv1alpha1.ArchS390X), false,
			"no term of the render matches: the probe never verified s390x"),
	)

	It("renders a set as one required term, the only OR-ed term of the render", func() {
		pod := memberPod(archMember(memberv1alpha1.ArchARM64, memberv1alpha1.ArchAMD64), true, fixtureClientNodePort, "")
		Expect(pod.Spec.NodeSelector).To(SatisfyAll(
			HaveKeyWithValue(osLabel, "linux"),
			HaveKeyWithValue(zoneLabel, archZone),
			HaveKeyWithValue(hostnameLabel, archPinnedNode),
			Not(HaveKey(archLabel)),
		), "only the OS is a selector; the set needs a match-any In expression")
		required := pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
		Expect(required.NodeSelectorTerms).To(HaveLen(1),
			"exactly one OR-ed term: every term a node can match on enforces the restriction")
		req := required.NodeSelectorTerms[0].MatchExpressions
		Expect(req).To(HaveLen(1))
		Expect(req[0].Key).To(Equal(archLabel))
		Expect(req[0].Operator).To(Equal(corev1.NodeSelectorOpIn))
		Expect(req[0].Values).To(Equal([]string{"amd64", "arm64"}), "sorted, so the render is canonical")
	})

	It("renders a set identically whatever order control listed it in", func() {
		a := memberPod(archMember("amd64", "arm64"), true, fixtureClientNodePort, "")
		b := memberPod(archMember("arm64", "amd64"), true, fixtureClientNodePort, "")
		Expect(podTemplateHash(a)).To(Equal(podTemplateHash(b)),
			"the field is a set; the render must not depend on its order")
	})

	It("keeps the hostPath data volume and the PVC preference under the restriction", func() {
		hostPath := memberPod(archMember(memberv1alpha1.ArchAMD64), true, fixtureClientNodePort, "")
		data := podVolume(hostPath, dataClaimName)
		Expect(data.HostPath).NotTo(BeNil(), "the pinned hostPath data placement is untouched")
		Expect(data.PersistentVolumeClaim).To(BeNil())
		Expect(hostPath.Spec.NodeSelector).To(HaveKeyWithValue(hostnameLabel, archPinnedNode),
			"the pinned data locality is preserved")

		pvc := memberPod(archPVCMember(memberv1alpha1.ArchAMD64, memberv1alpha1.ArchARM64), true, fixtureClientNodePort, "")
		claim := podVolume(pvc, dataClaimName)
		Expect(claim.HostPath).To(BeNil())
		Expect(claim.PersistentVolumeClaim).NotTo(BeNil(), "the claim still backs the member's data")
		Expect(pvc.Spec.NodeSelector).NotTo(HaveKey(hostnameLabel), "never a required pin for a PVC member")
		prefs := pvc.Spec.Affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution
		Expect(prefs).To(HaveLen(1), "the PVC member still prefers its adopted node")
		Expect(prefs[0].Preference.MatchExpressions[0].Values).To(ConsistOf(archPinnedNode))
		required := pvc.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
		Expect(required.NodeSelectorTerms).To(HaveLen(1), "the restriction rides alongside the preference")
		Expect(required.NodeSelectorTerms[0].MatchExpressions[0].Key).To(Equal(archLabel))
	})

	It("renders a member without the field exactly as before", func() {
		pod := memberPod(fixtureMember("new"), true, fixtureClientNodePort, "")
		Expect(pod.Spec.NodeSelector).To(Equal(map[string]string{hostnameLabel: archPinnedNode}),
			"the pre-#15 render: no os or arch entry is defaulted in")
		if pod.Spec.Affinity.NodeAffinity != nil {
			Expect(pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution).To(BeNil())
		}
		restricted := fixtureMember("new")
		restricted.Spec.VerifiedArchitectures = []string{memberv1alpha1.ArchAMD64}
		Expect(podTemplateHash(memberPod(restricted, true, fixtureClientNodePort, ""))).
			NotTo(Equal(podTemplateHash(pod)), "the restriction is part of the rendered spec; it rolls out through replacement")
	})

	It("keeps the rendered hash stable across adoption under the restriction", func() {
		unadopted := archMember(memberv1alpha1.ArchAMD64, memberv1alpha1.ArchARM64)
		unadopted.Spec.Advertisement = memberv1alpha1.MemberAdvertisement{}
		adopted := archMember(memberv1alpha1.ArchAMD64, memberv1alpha1.ArchARM64)
		Expect(podTemplateHash(memberPod(adopted, true, fixtureClientNodePort, ""))).
			To(Equal(podTemplateHash(memberPod(unadopted, true, fixtureClientNodePort, ""))),
				"the restriction is adoption-independent, like the pin it rides with")
	})

	It("counts the required arch term in the drift hash", func() {
		rendered := memberPod(archMember(memberv1alpha1.ArchAMD64, memberv1alpha1.ArchARM64), true, fixtureClientNodePort, "")
		stripped := rendered.DeepCopy()
		stripped.Spec.Affinity.NodeAffinity = nil // a pod an older operator rendered: unrestricted
		Expect(podTemplateHash(stripped)).NotTo(Equal(podTemplateHash(rendered)),
			"a pod missing the restriction reports drift and is rolled, it never keeps running unrestricted")
	})
})

// invalidArchMemberName names the fail-closed fixture below.
const invalidArchMemberName = "invalid-arch"

// TestReconcileFailsClosedOnInvalidVerifiedArchitectures is the member
// operator's own gate on verified architectures the renderer cannot
// project (#15), on the same terms as the effective configuration's
// gate: the CRD schema and the admission webhook reject them first; this
// covers one that slipped past them — a webhook outage, an older CRD —
// and holds the fail-closed shape: Reconcile errors, nothing is created,
// and no pod is ever shaped by a restriction the renderer does not
// support. A fake client stands in for the plane so the invalid Member
// exists without the API server's own validation.
func TestReconcileFailsClosedOnInvalidVerifiedArchitectures(t *testing.T) {
	ctx := context.Background()
	member := &memberv1alpha1.Member{
		ObjectMeta: metav1.ObjectMeta{Name: invalidArchMemberName, Namespace: testNamespace, UID: "uid-invalid-arch"},
		Spec: memberv1alpha1.MemberSpec{
			QuorumName: fixtureQuorum,
			MemberName: invalidArchMemberName,
			Image:      fixtureImage,
			TLS:        memberv1alpha1.MemberTLS{CASecretName: "invalid-ca", CertSecretName: invalidArchMemberName + "-tls"},
			// An architecture no probe can have verified: the value the CRD's
			// allowlist and the webhook both reject.
			VerifiedArchitectures: []string{"riscv64"},
		},
	}
	scheme := runtime.NewScheme()
	if err := memberv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(member).Build()

	r := &MemberReconciler{Client: c, Scheme: scheme, APIReader: c}
	_, err := r.Reconcile(ctx, reconcile.Request{
		NamespacedName: types.NamespacedName{Namespace: testNamespace, Name: invalidArchMemberName},
	})
	if err == nil {
		t.Fatal("expected reconcile to fail closed on invalid verifiedArchitectures, got success")
	}
	if !strings.Contains(err.Error(), "spec.verifiedArchitectures") {
		t.Errorf("reconcile error %q does not name spec.verifiedArchitectures", err)
	}

	// Nothing was created: no Service, PVC, ConfigMap or Pod.
	for _, objs := range []client.ObjectList{
		&corev1.ServiceList{}, &corev1.PersistentVolumeClaimList{},
		&corev1.ConfigMapList{}, &corev1.PodList{},
	} {
		if err := c.List(ctx, objs); err != nil {
			t.Fatal(err)
		}
		switch typed := objs.(type) {
		case *corev1.ServiceList:
			if len(typed.Items) != 0 {
				t.Errorf("services were created despite the invalid restriction: %d", len(typed.Items))
			}
		case *corev1.PersistentVolumeClaimList:
			if len(typed.Items) != 0 {
				t.Errorf("claims were created despite the invalid restriction: %d", len(typed.Items))
			}
		case *corev1.ConfigMapList:
			if len(typed.Items) != 0 {
				t.Errorf("config maps were created despite the invalid restriction: %d", len(typed.Items))
			}
		case *corev1.PodList:
			if len(typed.Items) != 0 {
				t.Errorf("pods were created despite the invalid restriction: %d", len(typed.Items))
			}
		}
	}
}

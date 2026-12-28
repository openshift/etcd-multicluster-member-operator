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

package v1alpha1

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

// operatorNamespace is the namespace the kustomize overlay deploys the
// operator into — the one the webhook's namespaceSelector excludes.
const operatorNamespace = "etcd-multicluster-member-operator"

// admissionMember clones the live fixture under a fresh name so every
// spec owns its own object through the real API server.
func admissionMember(name string) *memberv1alpha1.Member {
	m := liveMember()
	m.ResourceVersion = ""
	m.UID = ""
	m.Generation = 0
	m.Name = name
	m.Spec.MemberName = name
	m.Spec.TLS.CertSecretName = name + "-tls"
	m.Spec.DataDir = "/var/lib/kubelet/etcd-multicluster/cluster1/" + name
	return m
}

var _ = Describe("Member admission webhook", func() {
	BeforeEach(func() {
		// The quorum's namespace: named by the fleet identity (#54, ADR-0049),
		// labelled with the quorum it belongs to — the webhook checks a Member's
		// projection against those labels, not against the namespace name.
		err := k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
			Name: fixtureQuorum,
			Labels: map[string]string{
				memberv1alpha1.LabelQuorumName:      fixtureQuorum,
				memberv1alpha1.LabelQuorumNamespace: fixtureQuorum,
			},
		}})
		if apierrors.IsAlreadyExists(err) {
			return
		}
		Expect(err).NotTo(HaveOccurred())
	})

	It("admits a valid projected Member", func() {
		m := admissionMember("cluster1-valid")
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
	})

	It("rejects an image mutation", func() {
		m := admissionMember("cluster1-image")
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		m.Spec.Image = "quay.io/openshift/origin-etcd@sha256:deadbeef"
		err := k8sClient.Update(ctx, m)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("spec.image"))
		Expect(err.Error()).To(ContainSubstring(msgImmutable))
	})

	It("rejects a dataDir mutation", func() {
		m := admissionMember("cluster1-datadir")
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		m.Spec.DataDir = "/var/lib/kubelet/etcd-multicluster/cluster1/elsewhere"
		err := k8sClient.Update(ctx, m)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("spec.dataDir"))
		Expect(err.Error()).To(ContainSubstring(msgImmutable))
	})

	It("rejects clearing a set advertisement", func() {
		m := admissionMember("cluster1-advclear")
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		m.Spec.Advertisement = memberv1alpha1.MemberAdvertisement{}
		err := k8sClient.Update(ctx, m)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("spec.advertisement"))
		Expect(err.Error()).To(ContainSubstring("never cleared"))
	})

	It("admits a re-advertise with a new address and nodeName", func() {
		m := admissionMember("cluster1-readv")
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		m.Spec.Advertisement = memberv1alpha1.MemberAdvertisement{Address: fixtureReadvertiseAddress, NodeName: fixtureReadvertiseNode}
		Expect(k8sClient.Update(ctx, m)).To(Succeed())
	})

	It("admits an initialCluster rewrite (bootstrap completion)", func() {
		m := admissionMember("cluster1-bootstrap")
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		m.Spec.InitialCluster = append(m.Spec.InitialCluster,
			memberv1alpha1.MemberPeer{Name: "cluster1-dp2", PeerURL: "https://10.89.1.220:32611"})
		m.Spec.InitialClusterState = stateExisting
		Expect(k8sClient.Update(ctx, m)).To(Succeed())
	})

	It("admits setting the retention latch", func() {
		m := admissionMember("cluster1-latch")
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		m.Spec.RetainData = true
		Expect(k8sClient.Update(ctx, m)).To(Succeed())
	})

	It("rejects clearing the retention latch", func() {
		m := admissionMember("cluster1-unlatch")
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		m.Spec.RetainData = true
		Expect(k8sClient.Update(ctx, m)).To(Succeed())
		m.Spec.RetainData = false
		err := k8sClient.Update(ctx, m)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("spec.retainData"))
		Expect(err.Error()).To(ContainSubstring("one-way latch"))
	})

	It("admits a Member with a complete owner", func() {
		m := admissionMember("cluster1-owner")
		m.Spec.Owner = completeOwner()
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
	})

	It("admits a founding Member created with a restore, and its re-publish", func() {
		m := admissionMember("cluster1-restore")
		m.Spec.Restore = memberv1alpha1.MemberRestore{SecretName: fixtureRestoreSecret}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		Expect(k8sClient.Update(ctx, m)).To(Succeed(), "an unchanged re-publish of the restore is admitted")
	})

	It("rejects a restore on a joining Member", func() {
		m := admissionMember("cluster1-restorejoin")
		m.Spec.Restore = memberv1alpha1.MemberRestore{SecretName: fixtureRestoreSecret}
		m.Spec.InitialClusterState = stateExisting
		err := k8sClient.Create(ctx, m)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("spec.restore"))
		Expect(err.Error()).To(ContainSubstring("founding member"))
	})

	It("rejects adding a restore to a Member born without one", func() {
		m := admissionMember("cluster1-restoreadd")
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		m.Spec.Restore = memberv1alpha1.MemberRestore{SecretName: fixtureRestoreSecret}
		err := k8sClient.Update(ctx, m)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("spec.restore"))
		Expect(err.Error()).To(ContainSubstring(msgImmutable))
	})

	It("rejects changing and clearing a set restore", func() {
		m := admissionMember("cluster1-restoremut")
		m.Spec.Restore = memberv1alpha1.MemberRestore{SecretName: fixtureRestoreSecret}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		m.Spec.Restore.SecretName = fixtureRestoreSecret + "-2"
		err := k8sClient.Update(ctx, m)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("spec.restore"))
		Expect(err.Error()).To(ContainSubstring(msgImmutable))
		m.Spec.Restore = memberv1alpha1.MemberRestore{}
		err = k8sClient.Update(ctx, m)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("spec.restore"))
		Expect(err.Error()).To(ContainSubstring(msgImmutable))
	})

	It("admits a Member created with verifiedArchitectures, and its re-publish", func() {
		m := admissionMember("cluster1-archs")
		m.Spec.VerifiedArchitectures = []string{memberv1alpha1.ArchAMD64, memberv1alpha1.ArchARM64}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		Expect(k8sClient.Update(ctx, m)).To(Succeed(), "an unchanged re-publish of the set is admitted")
	})

	It("rejects an unsupported verifiedArchitecture at create", func() {
		// The CRD's CEL allowlist rejects the value before the webhook runs.
		m := admissionMember("cluster1-archbad")
		m.Spec.VerifiedArchitectures = []string{"riscv64"}
		err := k8sClient.Create(ctx, m)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("spec.verifiedArchitectures"))
		Expect(err.Error()).To(ContainSubstring("supported linux GOARCH"))
	})

	It("rejects a duplicate verifiedArchitecture at create", func() {
		// The list is a set: the CRD's structural validation rejects the
		// duplicate, and the webhook would reject it too if the schema
		// ever let it through.
		m := admissionMember("cluster1-archdup")
		m.Spec.VerifiedArchitectures = []string{memberv1alpha1.ArchAMD64, memberv1alpha1.ArchAMD64}
		err := k8sClient.Create(ctx, m)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("spec.verifiedArchitectures"))
	})

	It("rejects mutating verifiedArchitectures after create", func() {
		m := admissionMember("cluster1-archmut")
		m.Spec.VerifiedArchitectures = []string{memberv1alpha1.ArchAMD64}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		m.Spec.VerifiedArchitectures = []string{memberv1alpha1.ArchARM64}
		err := k8sClient.Update(ctx, m)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("spec.verifiedArchitectures"))
		Expect(err.Error()).To(ContainSubstring(msgImmutable))
		m.Spec.VerifiedArchitectures = nil
		err = k8sClient.Update(ctx, m)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("spec.verifiedArchitectures"))
		Expect(err.Error()).To(ContainSubstring(msgImmutable))
	})

	It("rejects a partially populated owner", func() {
		// The CRD schema requires all four owner fields, so a partial
		// owner never survives structural validation.
		m := admissionMember("cluster1-partial")
		m.Spec.Owner = completeOwner()
		m.Spec.Owner.ClusterID = ""
		err := k8sClient.Create(ctx, m)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("spec.owner.clusterID"))
	})

	It("rejects an owner name that is not the quorumName", func() {
		// The CRD's CEL rule enforces owner.name == spec.quorumName before
		// the webhook runs.
		m := admissionMember("cluster1-ownname")
		m.Spec.Owner = completeOwner()
		m.Spec.Owner.Name = fixtureOtherQuorum
		err := k8sClient.Create(ctx, m)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("owner.name must equal spec.quorumName"))
	})

	It("rejects each owner field mutated once", func() {
		mutations := []struct {
			name      string
			mutate    func(*memberv1alpha1.MemberOwner)
			fragments []string
		}{
			{"clusterid", func(o *memberv1alpha1.MemberOwner) { o.ClusterID = fixtureOtherUID },
				[]string{pathOwner, msgImmutable}},
			{"namespace", func(o *memberv1alpha1.MemberOwner) { o.Namespace = "hub-b" },
				[]string{pathOwner, msgImmutable}},
			{"uid", func(o *memberv1alpha1.MemberOwner) { o.UID = fixtureOtherUID },
				[]string{pathOwner, msgImmutable}},
			// A changed name also breaks the CEL quorumName rule, which
			// fires before the webhook's immutability check.
			{"name", func(o *memberv1alpha1.MemberOwner) { o.Name = fixtureOtherQuorum },
				[]string{"owner.name must equal spec.quorumName"}},
		}
		for _, tc := range mutations {
			m := admissionMember("cluster1-ownmut-" + tc.name)
			m.Spec.Owner = completeOwner()
			Expect(k8sClient.Create(ctx, m)).To(Succeed())
			tc.mutate(&m.Spec.Owner)
			err := k8sClient.Update(ctx, m)
			Expect(err).To(HaveOccurred(), "mutating owner."+tc.name)
			for _, fragment := range tc.fragments {
				Expect(err.Error()).To(ContainSubstring(fragment), "mutating owner."+tc.name)
			}
		}
	})

	It("rejects clearing a set owner", func() {
		m := admissionMember("cluster1-ownclear")
		m.Spec.Owner = completeOwner()
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		m.Spec.Owner = memberv1alpha1.MemberOwner{}
		err := k8sClient.Update(ctx, m)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(pathOwner))
		Expect(err.Error()).To(ContainSubstring(msgImmutable))
	})

	It("rejects adding an owner to a Member born without one", func() {
		m := admissionMember("cluster1-ownadd")
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		m.Spec.Owner = completeOwner()
		err := k8sClient.Update(ctx, m)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(pathOwner))
		Expect(err.Error()).To(ContainSubstring(msgImmutable))
	})

	It("admits a re-publish of an unchanged owner", func() {
		m := admissionMember("cluster1-ownsame")
		m.Spec.Owner = completeOwner()
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		Expect(k8sClient.Update(ctx, m)).To(Succeed())
	})

	It("admits delete", func() {
		m := admissionMember("cluster1-delete")
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		Expect(k8sClient.Delete(ctx, m)).To(Succeed())
	})

	It("defaults the ports before the webhook sees them", func() {
		// The create rule requires non-zero ports; this spec proves the
		// API server fills the CRD defaults (2379/2380) before the
		// webhook runs, so the rule never sees a zero.
		m := admissionMember("cluster1-ports")
		m.Spec.ClientPort, m.Spec.PeerPort = 0, 0
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		fetched := &memberv1alpha1.Member{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), fetched)).To(Succeed())
		Expect(fetched.Spec.ClientPort).To(Equal(int32(2379)))
		Expect(fetched.Spec.PeerPort).To(Equal(int32(2380)))
	})

	It("does not fire in the operator's own namespace", func() {
		// The namespaceSelector on the generated configuration excludes
		// the operator's namespace, so a broken webhook can never block
		// the namespace its own bookkeeping lives in. A Member that
		// violates the projection contract (namespace is not the quorum)
		// is therefore admitted there — through the real API server, not
		// by asserting on the manifest.
		err := k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: operatorNamespace}})
		if !apierrors.IsAlreadyExists(err) {
			Expect(err).NotTo(HaveOccurred())
		}
		m := admissionMember("cluster1-self")
		m.Namespace = operatorNamespace
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
	})
})

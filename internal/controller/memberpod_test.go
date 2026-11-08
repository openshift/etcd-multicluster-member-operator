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

	quorumv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
)

// fixtureMember builds a minimal QuorumMember for pod rendering.
func fixtureMember(clusterState string) *quorumv1alpha1.QuorumMember {
	return &quorumv1alpha1.QuorumMember{
		ObjectMeta: metav1.ObjectMeta{Name: "quorum1-dp2", Namespace: "quorum1"},
		Spec: quorumv1alpha1.QuorumMemberSpec{
			QuorumName:          "quorum1",
			MemberName:          "quorum1-dp2",
			Image:               "quay.io/openshift/origin-etcd@sha256:b525b63b604620a2b6c851917f220c12d3dfe46f35fe8d98ed86e89d2abbf8e5",
			NodeName:            "dp2-control-plane",
			AdvertisedAddress:   "10.89.0.4",
			InitialClusterToken: "quorum1",
			InitialClusterState: clusterState,
			InitialCluster: []quorumv1alpha1.MemberPeer{
				{Name: "quorum1-dp1", PeerURL: "https://10.89.0.3:12380"},
				{Name: "quorum1-dp2", PeerURL: "https://10.89.0.4:12380"},
			},
			TLS: quorumv1alpha1.QuorumMemberTLS{CASecretName: "quorum1-ca", CertSecretName: "quorum1-dp2-tls"},
		},
	}
}

var _ = Describe("memberPod rendering", func() {
	It("runs etcd and probes etcdctl from /usr/bin (OpenShift etcd layout)", func() {
		pod := memberPod(fixtureMember("new"), true)
		Expect(pod.Spec.Containers).To(HaveLen(1))
		Expect(pod.Spec.Containers[0].Command).To(Equal([]string{"/usr/bin/etcd"}))
		probe := pod.Spec.Containers[0].ReadinessProbe.ProbeHandler.Exec.Command
		Expect(probe[0]).To(Equal("/usr/bin/etcdctl"))
	})

	It("renders no wipe init container for a founding member", func() {
		pod := memberPod(fixtureMember("new"), false)
		Expect(pod.Spec.InitContainers).To(BeEmpty())
	})

	It("renders the one-shot wipe init container for a joining member", func() {
		m := fixtureMember("existing")
		pod := memberPod(m, false)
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
		first := memberPod(fixtureMember("existing"), false)
		Expect(first.Annotations[dataWipedAnnotation]).To(Equal("false"))
		later := memberPod(fixtureMember("existing"), true)
		Expect(later.Annotations[dataWipedAnnotation]).To(Equal("true"))
	})

	It("keeps the rendered spec hash independent of the wipe decision", func() {
		// The annotation carries the one-shot state; the spec (and so
		// podTemplateHash) must not, or every join would drift-recreate
		// its pod and node reboots could re-wipe a live member.
		wipe := memberPod(fixtureMember("existing"), false)
		keep := memberPod(fixtureMember("existing"), true)
		Expect(podTemplateHash(wipe)).To(Equal(podTemplateHash(keep)))
	})
})

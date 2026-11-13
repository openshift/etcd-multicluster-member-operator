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
	"k8s.io/apimachinery/pkg/util/intstr"
)

var _ = Describe("memberService rendering", func() {
	It("is a NodePort Service that leaves nodePort for the API server to assign", func() {
		svc := memberService(fixtureMember("new"))
		Expect(svc.Spec.Type).To(Equal(corev1.ServiceTypeNodePort))
		Expect(svc.Spec.ExternalTrafficPolicy).To(Equal(corev1.ServiceExternalTrafficPolicyLocal))
		Expect(svc.Spec.PublishNotReadyAddresses).To(BeTrue(),
			"bootstrap peers must be reachable before the member is Ready")
		Expect(svc.Name).To(Equal(fixtureMemberName))
		Expect(svc.Namespace).To(Equal(fixtureQuorum))
	})

	It("exposes client and peer, targeting the pod's listen ports", func() {
		svc := memberService(fixtureMember("new"))
		Expect(svc.Spec.Ports).To(HaveLen(2))
		Expect(svc.Spec.Ports[0].Name).To(Equal("client"))
		Expect(svc.Spec.Ports[0].Port).To(Equal(int32(2379)))
		Expect(svc.Spec.Ports[0].TargetPort).To(Equal(intstr.FromInt32(2379)))
		Expect(svc.Spec.Ports[0].NodePort).To(BeZero(), "nodePort is assigned by the plane's API server")
		Expect(svc.Spec.Ports[1].Name).To(Equal("peer"))
		Expect(svc.Spec.Ports[1].Port).To(Equal(int32(2380)))
		Expect(svc.Spec.Ports[1].TargetPort).To(Equal(intstr.FromInt32(2380)))
		Expect(svc.Spec.Ports[1].NodePort).To(BeZero())
	})

	It("selects the member pod and honours explicit pod ports", func() {
		m := fixtureMember("new")
		m.Spec.ClientPort, m.Spec.PeerPort = 12379, 12380
		svc := memberService(m)
		Expect(svc.Spec.Selector).To(Equal(memberLabels(m)))
		Expect(svc.Spec.Ports[0].TargetPort).To(Equal(intstr.FromInt32(12379)))
		Expect(svc.Spec.Ports[1].TargetPort).To(Equal(intstr.FromInt32(12380)))
	})

	It("uses Local traffic policy for a hostPath member", func() {
		// The advertised address is the pod's own node IP, so Local costs no
		// reachability and preserves the source address etcd's peer SAN check
		// matches (ADR-0036, superseding ADR-0032 D6).
		Expect(memberService(fixtureMember("new")).Spec.ExternalTrafficPolicy).
			To(Equal(corev1.ServiceExternalTrafficPolicyLocal))
	})

	It("uses Local traffic policy for a PVC-backed member", func() {
		// One code path for both backings: the pod may be rescheduled, but the
		// address follows it (re-advertise), so the Service never needs to
		// answer on a node that does not host the pod.
		svc := memberService(fixturePVCBackedMember("new"))
		Expect(svc.Spec.ExternalTrafficPolicy).To(Equal(corev1.ServiceExternalTrafficPolicyLocal))
		Expect(svc.Spec.PublishNotReadyAddresses).To(BeTrue(),
			"a Local Service publishes no endpoint for a not-Ready pod without it; bootstrap would deadlock")
		Expect(svc.Spec.Type).To(Equal(corev1.ServiceTypeNodePort))
	})
})

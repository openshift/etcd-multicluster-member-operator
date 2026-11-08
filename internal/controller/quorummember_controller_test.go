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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	quorumv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-quorum-operator-member/api/v1alpha1"
)

var _ = Describe("QuorumMember Controller", func() {
	Context("When reconciling a resource", func() {
		const (
			resourceName      = "test-resource"
			resourceNamespace = "default"
		)

		ctx := context.Background()

		typeNamespacedName := types.NamespacedName{
			Name:      resourceName,
			Namespace: resourceNamespace,
		}
		quorummember := &quorumv1alpha1.QuorumMember{}

		BeforeEach(func() {
			By("creating the custom resource for the Kind QuorumMember")
			err := k8sClient.Get(ctx, typeNamespacedName, quorummember)
			if err != nil && errors.IsNotFound(err) {
				resource := &quorumv1alpha1.QuorumMember{
					ObjectMeta: metav1.ObjectMeta{
						Name:      resourceName,
						Namespace: resourceNamespace,
					},
					Spec: quorumv1alpha1.QuorumMemberSpec{
						QuorumName:          "quorum1",
						MemberName:          resourceName,
						Image:               "kind-registry:5000/etcd-member:v3.5.35",
						NodeName:            "node-1",
						AdvertisedAddress:   "10.0.0.1",
						InitialClusterToken: "quorum1",
						InitialCluster: []quorumv1alpha1.MemberPeer{
							{Name: resourceName, PeerURL: "https://10.0.0.1:12380"},
						},
						TLS: quorumv1alpha1.QuorumMemberTLS{
							CASecretName:   "quorum1-ca",
							CertSecretName: resourceName + "-tls",
						},
					},
				}
				Expect(k8sClient.Create(ctx, resource)).To(Succeed())
			}
		})

		AfterEach(func() {
			// TODO(user): Cleanup logic after each test, like removing the resource instance.
			resource := &quorumv1alpha1.QuorumMember{}
			err := k8sClient.Get(ctx, typeNamespacedName, resource)
			Expect(err).NotTo(HaveOccurred())

			By("Cleanup the specific resource instance QuorumMember")
			Expect(k8sClient.Delete(ctx, resource)).To(Succeed())
		})
		It("should successfully reconcile the resource", func() {
			By("Reconciling the created resource")
			controllerReconciler := &QuorumMemberReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
			}

			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())
			// TODO(user): Add more specific assertions depending on your controller's reconciliation logic.
			// Example: If you expect a certain status condition after reconciliation, verify it here.
		})
	})
})

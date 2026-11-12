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

	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
)

var _ = Describe("Member Controller", func() {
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
		member := &memberv1alpha1.Member{}

		BeforeEach(func() {
			By("creating the custom resource for the Kind Member")
			err := k8sClient.Get(ctx, typeNamespacedName, member)
			if err != nil && errors.IsNotFound(err) {
				resource := &memberv1alpha1.Member{
					ObjectMeta: metav1.ObjectMeta{
						Name:      resourceName,
						Namespace: resourceNamespace,
					},
					Spec: memberv1alpha1.MemberSpec{
						QuorumName:          "cluster1",
						MemberName:          resourceName,
						Image:               "quay.io/openshift/origin-etcd@sha256:b525b63b604620a2b6c851917f220c12d3dfe46f35fe8d98ed86e89d2abbf8e5",
						Advertisement:       memberv1alpha1.MemberAdvertisement{NodeName: "node-1", Address: "10.0.0.1"},
						InitialClusterToken: "cluster1",
						InitialCluster: []memberv1alpha1.MemberPeer{
							{Name: resourceName, PeerURL: "https://10.0.0.1:12380"},
						},
						TLS: memberv1alpha1.MemberTLS{
							CASecretName:   "cluster1-ca",
							CertSecretName: resourceName + "-tls",
						},
					},
				}
				Expect(k8sClient.Create(ctx, resource)).To(Succeed())
			}
		})

		AfterEach(func() {
			resource := &memberv1alpha1.Member{}
			err := k8sClient.Get(ctx, typeNamespacedName, resource)
			Expect(err).NotTo(HaveOccurred())

			By("Cleanup the specific resource instance Member")
			Expect(k8sClient.Delete(ctx, resource)).To(Succeed())
		})
		It("should successfully reconcile the resource", func() {
			By("Reconciling the created resource")
			controllerReconciler := &MemberReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
			}

			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())
			// This scaffold test asserts only that Reconcile returns without error.
			// Behaviour is covered by the superproject end-to-end harness.
		})
	})
})

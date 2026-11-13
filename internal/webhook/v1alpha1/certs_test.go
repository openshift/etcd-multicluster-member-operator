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
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// certsNamespace isolates the certificate Secret from the admission specs.
const certsNamespace = "webhook-certs-test"

var _ = Describe("WebhookCerts", func() {
	BeforeEach(func() {
		err := k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: certsNamespace}})
		if !apierrors.IsAlreadyExists(err) {
			Expect(err).NotTo(HaveOccurred())
		}
	})

	It("mints the PKI on first start and reuses the stored CA on the next", func() {
		certs := NewWebhookCerts(certsNamespace, k8sClient)
		Expect(certs.Ensure(ctx)).To(Succeed())
		Expect(certs.CAReused()).To(BeFalse(), "a fresh namespace has no stored CA to reuse")
		Expect(certs.LeafNotAfter()).To(BeTemporally(">", time.Now()))

		secret := &corev1.Secret{}
		Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: certsNamespace, Name: webhookSecretName}, secret)).To(Succeed())
		Expect(secret.Data).To(HaveKey(caCertKey))
		Expect(secret.Data).To(HaveKey(caKeyKey))
		Expect(secret.Data).To(HaveKey(leafCertKey))
		Expect(secret.Data).To(HaveKey(leafKeyKey))
		bundle := certs.CABundle()
		Expect(bundle).NotTo(BeEmpty())

		again := NewWebhookCerts(certsNamespace, k8sClient)
		Expect(again.Ensure(ctx)).To(Succeed())
		Expect(again.CAReused()).To(BeTrue(), "the stored CA must survive a restart")
		Expect(again.CABundle()).To(Equal(bundle), "a reused CA keeps the caBundle stable")
	})

	It("rotates the leaf without touching the CA", func() {
		certs := NewWebhookCerts(certsNamespace, k8sClient)
		Expect(certs.Ensure(ctx)).To(Succeed())
		before, bundle := leafSerial(certs), certs.CABundle()

		Expect(certs.Rotate(ctx)).To(Succeed())
		Expect(leafSerial(certs)).NotTo(Equal(before), "a rotation must issue a new leaf")
		Expect(certs.LeafNotAfter()).To(BeTemporally(">", time.Now().Add(leafValidity-time.Hour)),
			"the rotated leaf carries a full lifetime")
		Expect(certs.CABundle()).To(Equal(bundle), "a leaf roll must not change the caBundle")

		serving, err := certs.GetCertificate(nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(serving).NotTo(BeNil())
	})

	It("patches the caBundle idempotently", func() {
		certs := NewWebhookCerts(certsNamespace, k8sClient)
		Expect(certs.Ensure(ctx)).To(Succeed())

		// The deployed configuration carries the kustomize namePrefix;
		// envtest installs the unprefixed one, so the patch target is
		// created here as it exists on a plane.
		url := "https://127.0.0.1:9443/validate"
		config := &admissionregistrationv1.ValidatingWebhookConfiguration{
			ObjectMeta: metav1.ObjectMeta{Name: webhookConfigName},
			Webhooks: []admissionregistrationv1.ValidatingWebhook{{
				Name:                    "vmember-v1alpha1.kb.io",
				ClientConfig:            admissionregistrationv1.WebhookClientConfig{URL: &url},
				AdmissionReviewVersions: []string{"v1"},
				SideEffects:             &sideEffectsNone,
			}},
		}
		Expect(k8sClient.Create(ctx, config)).To(Succeed())

		Expect(certs.PatchCABundle(ctx)).To(Succeed())
		fetched := &admissionregistrationv1.ValidatingWebhookConfiguration{}
		Expect(k8sClient.Get(ctx, client.ObjectKey{Name: webhookConfigName}, fetched)).To(Succeed())
		Expect(fetched.Webhooks[0].ClientConfig.CABundle).To(Equal(certs.CABundle()))

		// An equal bundle is not written again.
		version := fetched.ResourceVersion
		Expect(certs.PatchCABundle(ctx)).To(Succeed())
		Expect(k8sClient.Get(ctx, client.ObjectKey{Name: webhookConfigName}, fetched)).To(Succeed())
		Expect(fetched.ResourceVersion).To(Equal(version), "an unchanged caBundle must not be written")
	})
})

// sideEffectsNone is a pointer to the SideEffectClass the scratch
// configuration carries.
var sideEffectsNone = admissionregistrationv1.SideEffectClassNone

// leafSerial returns the serving leaf's serial number.
func leafSerial(certs *WebhookCerts) string {
	serving, err := certs.GetCertificate(nil)
	ExpectWithOffset(1, err).NotTo(HaveOccurred())
	return serving.Leaf.SerialNumber.String()
}

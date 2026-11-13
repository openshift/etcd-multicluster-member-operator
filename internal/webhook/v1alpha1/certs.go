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
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"sync/atomic"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

// The names the kustomize overlay's namePrefix produces (config/default):
// the Service the API server dials, the Secret the PKI lives in, and the
// ValidatingWebhookConfiguration whose caBundle this operator patches.
const (
	webhookServiceName = "etcd-multicluster-member-operator-webhook-service"
	webhookSecretName  = "etcd-multicluster-member-operator-webhook-cert"
	webhookConfigName  = "etcd-multicluster-member-operator-validating-webhook-configuration"
)

// Secret keys. Beyond the ca.crt/tls.crt/tls.key serving triple the CA's
// private key is persisted as ca.key: without it every restart that finds
// a due rotation would have to mint a new CA and change the caBundle —
// the one event the leaf-only rotation policy exists to avoid.
const (
	caCertKey   = "ca.crt"
	caKeyKey    = "ca.key"
	leafCertKey = "tls.crt"
	leafKeyKey  = "tls.key"
)

// Certificate lifetimes and the rotation policy (#41): a ten-year
// self-signed CA whose certificate is patched into the
// ValidatingWebhookConfiguration once, and a one-year leaf re-issued in
// place whenever less than thirty percent of its lifetime remains —
// checked hourly and at startup. The CA is reused across restarts, so a
// leaf roll never touches the caBundle; rotating the CA itself is a
// runbook item on the CA's ten-year horizon, out of scope here.
const (
	caValidity          = 10 * 365 * 24 * time.Hour
	leafValidity        = 365 * 24 * time.Hour
	rotateWhenRemaining = 0.3
	rotationCheckEvery  = time.Hour
	certificateBackdate = time.Hour
	webhookCommonName   = "etcd-multicluster-member-operator-webhook"
)

// WebhookCerts generates, persists and rotates the serving certificate of
// the data-plane webhook. There is no cert-manager on the planes (the
// ADR-0018 blocker) and no stable owner object for the Secret: the
// operator is its own CA, the material lives unowned in a Secret in the
// operator's namespace, and a leaf rotation swaps the certificate the TLS
// handshake serves through an atomic pointer without restarting the
// process. The zero value is not usable; construct with NewWebhookCerts.
type WebhookCerts struct {
	namespace string
	reader    client.Client

	ca       *x509.Certificate
	caKey    *ecdsa.PrivateKey
	caBundle []byte
	caReused bool

	leaf atomic.Pointer[tls.Certificate]
}

// NewWebhookCerts builds the webhook PKI manager for the operator's
// namespace. The client must talk to the plane's API server directly (no
// cache): certificate reads and writes happen before the manager starts
// and outside its caches.
func NewWebhookCerts(namespace string, reader client.Client) *WebhookCerts {
	return &WebhookCerts{namespace: namespace, reader: reader}
}

// Ensure loads the serving PKI from the operator's Secret, minting it on
// first start. Stored material is reused when it parses, chains and is
// still inside its rotation window; a leaf past its window is re-issued
// in place, and an unusable CA (missing, corrupt, key mismatch or
// expired) forces a fresh CA with it. It leaves a usable leaf in memory,
// so it must run before the webhook server accepts handshakes.
func (w *WebhookCerts) Ensure(ctx context.Context) error {
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: w.namespace, Name: webhookSecretName}}
	if err := w.reader.Get(ctx, client.ObjectKeyFromObject(secret), secret); err != nil {
		if !apierrors.IsNotFound(err) {
			return fmt.Errorf("reading webhook certificate Secret: %w", err)
		}
		w.caReused = false
		return w.issue(ctx, secret)
	}

	ca, caKey, err := parseCA(secret.Data[caCertKey], secret.Data[caKeyKey])
	if err != nil || time.Now().After(ca.NotAfter) {
		w.caReused = false
		return w.issue(ctx, secret)
	}
	w.ca, w.caKey, w.caBundle, w.caReused = ca, caKey, certificatePEM(ca), true

	leafCert, leafKey, err := parseLeaf(secret.Data[leafCertKey], secret.Data[leafKeyKey])
	if err != nil || !signedBy(leafCert, ca) || w.needsRotation(time.Now()) {
		return w.rotateLeaf(ctx, secret)
	}
	w.setLeaf(leafCert, leafKey)
	return nil
}

// Rotate issues a fresh leaf signed by the current CA and persists it.
// The CA and therefore the caBundle are untouched: a leaf roll is
// invisible to the API server's clients.
func (w *WebhookCerts) Rotate(ctx context.Context) error {
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: w.namespace, Name: webhookSecretName}}
	if err := w.reader.Get(ctx, client.ObjectKeyFromObject(secret), secret); err != nil {
		return fmt.Errorf("reading webhook certificate Secret: %w", err)
	}
	return w.rotateLeaf(ctx, secret)
}

// GetCertificate serves the current leaf to the TLS handshake. It is set
// as tls.Config.GetCertificate, so a rotation takes effect on the next
// connection without restarting the webhook server.
func (w *WebhookCerts) GetCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	if leaf := w.leaf.Load(); leaf != nil {
		return leaf, nil
	}
	return nil, errors.New("webhook serving certificate is not ready")
}

// CABundle returns the PEM-encoded CA certificate to patch into the
// ValidatingWebhookConfiguration. It is stable for the CA's lifetime.
func (w *WebhookCerts) CABundle() []byte {
	return w.caBundle
}

// CAReused reports whether the last Ensure found the stored CA usable.
func (w *WebhookCerts) CAReused() bool {
	return w.caReused
}

// LeafNotAfter returns the current leaf's expiry; the zero time when no
// leaf is loaded.
func (w *WebhookCerts) LeafNotAfter() time.Time {
	if leaf := w.leaf.Load(); leaf != nil && leaf.Leaf != nil {
		return leaf.Leaf.NotAfter
	}
	return time.Time{}
}

// +kubebuilder:rbac:groups=admissionregistration.k8s.io,resources=validatingwebhookconfigurations,verbs=get;patch

// Start runs the certificate lifecycle as a manager.Runnable: it patches
// the CA bundle into the ValidatingWebhookConfiguration at start, then
// checks the rotation window hourly, re-issuing the leaf and re-patching
// the bundle when it closes. The CA never changes on a leaf roll, so the
// re-patch is an idempotent no-op in the normal case.
func (w *WebhookCerts) Start(ctx context.Context) error {
	log := logf.FromContext(ctx)
	if err := w.patchCABundleWithRetry(ctx); err != nil {
		return err
	}
	log.Info("Patched webhook CA bundle", "configuration", webhookConfigName)

	ticker := time.NewTicker(rotationCheckEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if !w.needsRotation(time.Now()) {
				continue
			}
			if err := w.Rotate(ctx); err != nil {
				// A failed rotation is logged and retried on the next
				// tick: the current leaf keeps serving until it succeeds.
				log.Error(err, "Failed to rotate the webhook serving certificate")
				continue
			}
			log.Info("Rotated the webhook serving certificate", "notAfter", w.LeafNotAfter())
			if err := w.PatchCABundle(ctx); err != nil {
				log.Error(err, "Failed to re-patch the webhook CA bundle")
			}
		}
	}
}

// PatchCABundle writes the CA certificate into every webhook's caBundle
// of the operator's ValidatingWebhookConfiguration. The write is a merge
// patch of the object as read, with only the caBundle changed — the verb
// the manager's ClusterRole grants (get;patch), not update — and it is
// skipped when the bundle already matches, so it is safe to call
// repeatedly. The webhooks list is atomic in the API, so the patch
// carries the list as read; with one webhook and one writer that is the
// narrowest write available without server-side apply.
func (w *WebhookCerts) PatchCABundle(ctx context.Context) error {
	config := &admissionregistrationv1.ValidatingWebhookConfiguration{}
	if err := w.reader.Get(ctx, client.ObjectKey{Name: webhookConfigName}, config); err != nil {
		return fmt.Errorf("reading ValidatingWebhookConfiguration: %w", err)
	}
	base := config.DeepCopy()
	changed := false
	for i := range config.Webhooks {
		if !bytes.Equal(config.Webhooks[i].ClientConfig.CABundle, w.caBundle) {
			config.Webhooks[i].ClientConfig.CABundle = w.caBundle
			changed = true
		}
	}
	if !changed {
		return nil
	}
	return w.reader.Patch(ctx, config, client.MergeFrom(base))
}

// The startup patch retry window: long enough to ride out a transient
// API error, short enough that a mis-permissioned operator fails
// visibly instead of crashlooping forever.
const (
	caBundlePatchWindow = 30 * time.Second
	caBundleRetryDelay  = time.Second
)

// patchCABundleWithRetry patches the caBundle with bounded exponential
// backoff: a transient API error at startup must not crashloop the
// operator, but a persistent one stays fatal — with failurePolicy Fail
// and an empty caBundle every Member write is rejected fail-closed, and
// an operator that pretended to serve would hide that. The terminal
// error names the object, the verb and the RBAC rule to check, because
// a verb/permission mismatch is the failure that presents this way.
func (w *WebhookCerts) patchCABundleWithRetry(ctx context.Context) error {
	log := logf.FromContext(ctx)
	deadline := time.Now().Add(caBundlePatchWindow)
	delay := caBundleRetryDelay
	for {
		err := w.PatchCABundle(ctx)
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("patching caBundle of ValidatingWebhookConfiguration %q (verb: patch): %w; check the manager ClusterRole grants get;patch on validatingwebhookconfigurations", webhookConfigName, err)
		}
		log.Error(err, "Failed to patch the webhook CA bundle, will retry", "delay", delay.String())
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
		delay *= 2
	}
}

// issue mints a fresh CA and leaf, replacing the Secret's content.
func (w *WebhookCerts) issue(ctx context.Context, secret *corev1.Secret) error {
	ca, caKey, err := newCA(time.Now())
	if err != nil {
		return fmt.Errorf("minting webhook CA: %w", err)
	}
	w.ca, w.caKey, w.caBundle = ca, caKey, certificatePEM(ca)
	return w.rotateLeaf(ctx, secret)
}

// rotateLeaf mints a leaf signed by the current CA, stores it in memory
// and persists the full PKI.
func (w *WebhookCerts) rotateLeaf(ctx context.Context, secret *corev1.Secret) error {
	cert, key, err := w.newLeaf(time.Now())
	if err != nil {
		return fmt.Errorf("minting webhook serving certificate: %w", err)
	}
	w.setLeaf(cert, key)

	caKeyPEM, err := keyPEM(w.caKey)
	if err != nil {
		return fmt.Errorf("encoding webhook CA key: %w", err)
	}
	leafKeyPEM, err := keyPEM(key)
	if err != nil {
		return fmt.Errorf("encoding webhook serving key: %w", err)
	}
	secret.Type = corev1.SecretTypeOpaque
	secret.Data = map[string][]byte{
		caCertKey:   certificatePEM(w.ca),
		caKeyKey:    caKeyPEM,
		leafCertKey: certificatePEM(cert),
		leafKeyKey:  leafKeyPEM,
	}
	if secret.UID == "" {
		return w.reader.Create(ctx, secret)
	}
	return w.reader.Update(ctx, secret)
}

// setLeaf publishes a leaf for the TLS handshake.
func (w *WebhookCerts) setLeaf(cert *x509.Certificate, key *ecdsa.PrivateKey) {
	w.leaf.Store(&tls.Certificate{
		Certificate: [][]byte{cert.Raw, w.ca.Raw},
		PrivateKey:  key,
		Leaf:        cert,
	})
}

// needsRotation reports whether the leaf is inside its last thirty
// percent of lifetime, or missing altogether.
func (w *WebhookCerts) needsRotation(now time.Time) bool {
	leaf := w.leaf.Load()
	if leaf == nil || leaf.Leaf == nil {
		return true
	}
	lifetime := leaf.Leaf.NotAfter.Sub(leaf.Leaf.NotBefore)
	return leaf.Leaf.NotAfter.Sub(now) < time.Duration(float64(lifetime)*rotateWhenRemaining)
}

// newCA mints the self-signed webhook CA: ECDSA P-256, valid for caValidity.
func newCA(now time.Time) (*x509.Certificate, *ecdsa.PrivateKey, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	serial, err := serialNumber()
	if err != nil {
		return nil, nil, err
	}
	template := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: webhookCommonName + "-ca"},
		NotBefore:             now.Add(-certificateBackdate),
		NotAfter:              now.Add(caValidity),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	return createCertificate(template, template, key, key)
}

// newLeaf mints the serving certificate: ECDSA P-256, valid for
// leafValidity, covering the webhook Service's cluster-local names plus
// localhost for direct probes, with both server and client auth usages.
func (w *WebhookCerts) newLeaf(now time.Time) (*x509.Certificate, *ecdsa.PrivateKey, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	serial, err := serialNumber()
	if err != nil {
		return nil, nil, err
	}
	svc := webhookServiceName + "." + w.namespace
	template := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: webhookCommonName},
		NotBefore:    now.Add(-certificateBackdate),
		NotAfter:     now.Add(leafValidity),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		DNSNames:     []string{svc + ".svc", svc + ".svc.cluster.local", "localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	return createCertificate(template, w.ca, key, w.caKey)
}

// createCertificate signs template with issuerKey and parses the result.
func createCertificate(template, issuer *x509.Certificate, key, issuerKey *ecdsa.PrivateKey) (*x509.Certificate, *ecdsa.PrivateKey, error) {
	der, err := x509.CreateCertificate(rand.Reader, template, issuer, &key.PublicKey, issuerKey)
	if err != nil {
		return nil, nil, err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, nil, err
	}
	return cert, key, nil
}

// parseCA reads the stored CA certificate and key and checks they belong
// together.
func parseCA(certPEM, keyPEM []byte) (*x509.Certificate, *ecdsa.PrivateKey, error) {
	cert, err := parseCertificatePEM(certPEM)
	if err != nil {
		return nil, nil, err
	}
	if !cert.IsCA {
		return nil, nil, errors.New("stored webhook CA certificate is not a CA")
	}
	key, err := parseKeyPEM(keyPEM)
	if err != nil {
		return nil, nil, err
	}
	if !keyMatches(cert, key) {
		return nil, nil, errors.New("stored webhook CA key does not match its certificate")
	}
	return cert, key, nil
}

// parseLeaf reads the stored serving certificate and key and checks they
// belong together.
func parseLeaf(certPEM, keyPEM []byte) (*x509.Certificate, *ecdsa.PrivateKey, error) {
	cert, err := parseCertificatePEM(certPEM)
	if err != nil {
		return nil, nil, err
	}
	key, err := parseKeyPEM(keyPEM)
	if err != nil {
		return nil, nil, err
	}
	if !keyMatches(cert, key) {
		return nil, nil, errors.New("stored webhook serving key does not match its certificate")
	}
	return cert, key, nil
}

// signedBy reports whether leaf's signature verifies against ca.
func signedBy(leaf, ca *x509.Certificate) bool {
	return leaf.CheckSignatureFrom(ca) == nil
}

// keyMatches reports whether the private key belongs to the certificate.
func keyMatches(cert *x509.Certificate, key *ecdsa.PrivateKey) bool {
	public, ok := cert.PublicKey.(*ecdsa.PublicKey)
	return ok && public.Equal(&key.PublicKey)
}

// serialNumber draws a random certificate serial number.
func serialNumber() (*big.Int, error) {
	limit := new(big.Int).Lsh(big.NewInt(1), 128)
	return rand.Int(rand.Reader, limit)
}

// certificatePEM encodes a certificate for the Secret.
func certificatePEM(cert *x509.Certificate) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw})
}

// keyPEM encodes a private key as PKCS#8 for the Secret.
func keyPEM(key *ecdsa.PrivateKey) ([]byte, error) {
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, err
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), nil
}

// parseCertificatePEM decodes one PEM certificate.
func parseCertificatePEM(pemBytes []byte) (*x509.Certificate, error) {
	block, _ := pem.Decode(pemBytes)
	if block == nil || block.Type != "CERTIFICATE" {
		return nil, errors.New("no certificate PEM block")
	}
	return x509.ParseCertificate(block.Bytes)
}

// parseKeyPEM decodes one PKCS#8 PEM private key.
func parseKeyPEM(pemBytes []byte) (*ecdsa.PrivateKey, error) {
	block, _ := pem.Decode(pemBytes)
	if block == nil || block.Type != "PRIVATE KEY" {
		return nil, errors.New("no private key PEM block")
	}
	key, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, err
	}
	ecdsaKey, ok := key.(*ecdsa.PrivateKey)
	if !ok {
		return nil, errors.New("private key is not ECDSA")
	}
	return ecdsaKey, nil
}

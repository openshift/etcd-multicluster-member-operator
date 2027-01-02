//go:debug fips140=on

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

package main

import (
	"context"
	"crypto/tls"
	"flag"
	"os"
	"strings"

	// Import all Kubernetes client auth plugins (e.g. Azure, GCP, OIDC, etc.)
	// to ensure that exec-entrypoint and run can make use of them.
	_ "k8s.io/client-go/plugin/pkg/client/auth"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-member-operator/internal/controller"
	"github.com/openshift/etcd-multicluster-member-operator/internal/fips"
	webhookv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/internal/webhook/v1alpha1"
	// +kubebuilder:scaffold:imports
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))

	utilruntime.Must(memberv1alpha1.AddToScheme(scheme))
	// +kubebuilder:scaffold:scheme
}

// nolint:gocyclo
func main() {
	var metricsAddr string
	var metricsCertPath, metricsCertName, metricsCertKey string
	var webhookCertPath, webhookCertName, webhookCertKey string
	var webhookPort int
	var enableLeaderElection bool
	var probeAddr string
	var secureMetrics bool
	var enableHTTP2 bool
	var requireFIPS bool
	var tlsOpts []func(*tls.Config)
	flag.StringVar(&metricsAddr, "metrics-bind-address", "0", "The address the metrics endpoint binds to. "+
		"Use :8443 for HTTPS or :8080 for HTTP, or leave as 0 to disable the metrics service.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false,
		"Enable leader election for controller manager. "+
			"Enabling this will ensure there is only one active controller manager.")
	flag.BoolVar(&secureMetrics, "metrics-secure", true,
		"If set, the metrics endpoint is served securely via HTTPS. Use --metrics-secure=false to use HTTP instead.")
	flag.StringVar(&webhookCertPath, "webhook-cert-path", "", "The directory that contains the webhook certificate.")
	flag.StringVar(&webhookCertName, "webhook-cert-name", "tls.crt", "The name of the webhook certificate file.")
	flag.StringVar(&webhookCertKey, "webhook-cert-key", "tls.key", "The name of the webhook key file.")
	flag.IntVar(&webhookPort, "webhook-port", 9443, "Port the webhook server listens on. "+
		"Defaults to 9443. Set -1 to disable the webhook server.")
	flag.StringVar(&metricsCertPath, "metrics-cert-path", "",
		"The directory that contains the metrics server certificate.")
	flag.StringVar(&metricsCertName, "metrics-cert-name", "tls.crt", "The name of the metrics server certificate file.")
	flag.StringVar(&metricsCertKey, "metrics-cert-key", "tls.key", "The name of the metrics server key file.")
	flag.BoolVar(&enableHTTP2, "enable-http2", false,
		"If set, HTTP/2 will be enabled for the metrics and webhook servers")
	flag.BoolVar(&requireFIPS, "require-fips", true,
		"Refuse to start unless Go's FIPS 140-3 mode is active. FIPS is the "+
			"build baseline (ADR-0033); set false only for a deliberate non-FIPS run.")
	opts := zap.Options{
		Development: true,
	}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	// FIPS is the build baseline (#14, ADR-0033). Report the mode this
	// process actually got — GODEBUG can be supplied by the container
	// environment, so the build configuration is not proof — and fail closed
	// when the mode is required but inactive rather than serving traffic with
	// non-compliant crypto.
	setupLog.Info("FIPS 140-3 mode",
		"enabled", fips.Enabled(), "required", requireFIPS, "module", fips.Module())
	if err := fips.Enforce(requireFIPS); err != nil {
		setupLog.Error(err, "refusing to start")
		os.Exit(1)
	}

	// if the enable-http2 flag is false (the default), http/2 should be disabled
	// due to its vulnerabilities. More specifically, disabling http/2 will
	// prevent from being vulnerable to the HTTP/2 Stream Cancellation and
	// Rapid Reset CVEs. For more information see:
	// - https://github.com/advisories/GHSA-qppj-fm5r-hxr3
	// - https://github.com/advisories/GHSA-4374-p667-p6c8
	disableHTTP2 := func(c *tls.Config) {
		setupLog.Info("Disabling HTTP/2")
		c.NextProtos = []string{"http/1.1"}
	}

	if !enableHTTP2 {
		tlsOpts = append(tlsOpts, disableHTTP2)
	}

	// The operator's own namespace: the webhook's certificate Secret lives
	// here, and the retained-claim sweep records its events here.
	podNamespace, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace")
	if err != nil {
		setupLog.Error(err, "Failed to read the operator namespace")
		os.Exit(1)
	}
	operatorNamespace := strings.TrimSpace(string(podNamespace))

	// Initial webhook TLS options
	webhookTLSOpts := tlsOpts
	webhookServerOptions := webhook.Options{
		TLSOpts: webhookTLSOpts,
		Port:    webhookPort,
	}

	// The Member admission webhook serves with certificates the operator
	// manages itself when no external --webhook-cert-path is supplied (#41;
	// no cert-manager on the planes, ADR-0018). When installed via OLM
	// webhookdefinitions, OLM mounts its managed serving certificate at
	// --webhook-cert-path (/apiserver.local.config/certificates) and owns
	// the ValidatingWebhookConfiguration, so self-managed PKI is skipped
	// while the validator remains registered. webhookPort < 0 is the
	// documented escape hatch: no certificate management, no caBundle
	// patching and no validator registration at all.
	cfg := ctrl.GetConfigOrDie()
	var certs *webhookv1alpha1.WebhookCerts
	if shouldManageWebhookCerts(webhookPort, webhookCertPath) {
		certs = ensureWebhookCerts(webhookPort, operatorNamespace, cfg)
		if certs != nil {
			webhookServerOptions.TLSOpts = append(webhookServerOptions.TLSOpts, func(c *tls.Config) {
				c.GetCertificate = certs.GetCertificate
			})
		}
	}

	if len(webhookCertPath) > 0 {
		setupLog.Info("Initializing webhook certificate watcher using provided certificates",
			"webhook-cert-path", webhookCertPath, "webhook-cert-name", webhookCertName, "webhook-cert-key", webhookCertKey)

		webhookServerOptions.CertDir = webhookCertPath
		webhookServerOptions.CertName = webhookCertName
		webhookServerOptions.KeyName = webhookCertKey
	}

	webhookServer := webhook.NewServer(webhookServerOptions)

	// Metrics endpoint is enabled in 'config/default/kustomization.yaml'. The Metrics options configure the server.
	// More info:
	// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.25.0/pkg/metrics/server
	// - https://book.kubebuilder.io/reference/metrics.html
	metricsServerOptions := metricsserver.Options{
		BindAddress:   metricsAddr,
		SecureServing: secureMetrics,
		TLSOpts:       tlsOpts,
	}

	if secureMetrics {
		// FilterProvider is used to protect the metrics endpoint with authn/authz.
		// These configurations ensure that only authorized users and service accounts
		// can access the metrics endpoint. The RBAC are configured in 'config/rbac/kustomization.yaml'. More info:
		// https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.25.0/pkg/metrics/filters#WithAuthenticationAndAuthorization
		metricsServerOptions.FilterProvider = filters.WithAuthenticationAndAuthorization
	}

	// If the certificate is not specified, controller-runtime will automatically
	// generate self-signed certificates for the metrics server. While convenient for development and testing,
	// this setup is not recommended for production.
	//
	// Metrics certificates are not managed by cert-manager. To do so, enable
	// - [METRICS-WITH-CERTS] at config/default/kustomization.yaml and
	// - [PROMETHEUS-WITH-CERTS] at config/prometheus/kustomization.yaml.
	if len(metricsCertPath) > 0 {
		setupLog.Info("Initializing metrics certificate watcher using provided certificates",
			"metrics-cert-path", metricsCertPath, "metrics-cert-name", metricsCertName, "metrics-cert-key", metricsCertKey)

		metricsServerOptions.CertDir = metricsCertPath
		metricsServerOptions.CertName = metricsCertName
		metricsServerOptions.KeyName = metricsCertKey
	}

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsServerOptions,
		WebhookServer:          webhookServer,
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       "d2ff4c6e.io",
		// LeaderElectionReleaseOnCancel defines if the leader should step down voluntarily
		// when the Manager ends. This requires the binary to immediately end when the
		// Manager is stopped, otherwise, this setting is unsafe. Setting this significantly
		// speeds up voluntary leader transitions as the new leader don't have to wait
		// LeaseDuration time first.
		//
		// In the default scaffold provided, the program ends immediately after
		// the manager stops, so would be fine to enable this option. However,
		// if you are doing or is intended to do any operation such as perform cleanups
		// after the manager stops then its usage might be unsafe.
		// LeaderElectionReleaseOnCancel: true,
	})
	if err != nil {
		setupLog.Error(err, "Failed to start manager")
		os.Exit(1)
	}

	if err := (&controller.MemberReconciler{
		Client: mgr.GetClient(),
		Scheme: mgr.GetScheme(),
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "member")
		os.Exit(1)
	}
	// +kubebuilder:scaffold:builder

	// The retained-claim sweep (#42) collects data claims a deleted Member
	// retained when no successor Member ever adopted them. It runs as a
	// leader-elected runnable on a direct client, away from the informer
	// caches: it lists claims cluster-wide on a slow ticker.
	sweepClient, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		setupLog.Error(err, "Failed to build the retained-claim sweep client")
		os.Exit(1)
	}
	if err := mgr.Add(&controller.RetainedClaimSweep{
		Client:            sweepClient,
		OperatorNamespace: operatorNamespace,
	}); err != nil {
		setupLog.Error(err, "Failed to add the retained-claim sweep")
		os.Exit(1)
	}

	// The admission rules are enforced on the plane itself (#41). The
	// validator registers whenever webhookPort >= 0 (both self-managed PKI
	// and OLM-mounted --webhook-cert-path); the self-managed certificate
	// lifecycle runnable runs only when the operator owns its own PKI.
	if shouldRegisterWebhook(webhookPort) {
		if err := webhookv1alpha1.SetupMemberWebhookWithManager(mgr); err != nil {
			setupLog.Error(err, "Failed to create webhook", "webhook", "Member")
			os.Exit(1)
		}
	}
	if certs != nil {
		if err := mgr.Add(certs); err != nil {
			setupLog.Error(err, "Failed to add the webhook certificate runnable")
			os.Exit(1)
		}
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("Starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "Failed to run manager")
		os.Exit(1)
	}
}

// shouldRegisterWebhook reports whether the Member validating admission
// webhook should be registered with the manager.
func shouldRegisterWebhook(webhookPort int) bool {
	return webhookPort >= 0
}

// shouldManageWebhookCerts reports whether the operator should mint and
// rotate its own webhook serving PKI and patch the kustomize
// ValidatingWebhookConfiguration. When --webhook-cert-path is supplied (for
// example by OLM webhookdefinitions), the external certificate manager owns
// both the serving certificate and the webhook configuration.
func shouldManageWebhookCerts(webhookPort int, webhookCertPath string) bool {
	return shouldRegisterWebhook(webhookPort) && webhookCertPath == ""
}

// ensureWebhookCerts loads or mints the Member webhook's serving
// certificate before the manager starts. It returns nil when the webhook
// is disabled (webhookPort < 0), skipping certificate management and with
// it the caBundle patching and validator registration in main. The client
// it builds talks to the API server directly: the certificate is ensured
// and patched before the manager's caches exist, and the rotation
// runnable writes outside them.
func ensureWebhookCerts(webhookPort int, operatorNamespace string, cfg *rest.Config) *webhookv1alpha1.WebhookCerts {
	if webhookPort < 0 {
		return nil
	}
	certClient, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		setupLog.Error(err, "Failed to build the webhook certificate client")
		os.Exit(1)
	}
	certs := webhookv1alpha1.NewWebhookCerts(operatorNamespace, certClient)
	if err := certs.Ensure(context.Background()); err != nil {
		setupLog.Error(err, "Failed to ensure the webhook serving certificate")
		os.Exit(1)
	}
	setupLog.Info("Webhook serving certificate ready",
		"notAfter", certs.LeafNotAfter(), "caReused", certs.CAReused())
	return certs
}

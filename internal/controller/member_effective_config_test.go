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
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

// invalidConfigMemberName names the fail-closed fixture below.
const invalidConfigMemberName = "invalid-cfg"

// TestReconcileFailsClosedOnInvalidEffectiveConfig is the member
// operator's own gate on an effective configuration the renderer cannot
// launch (#15). The CRD schema and the admission webhook reject such a
// config first; this covers one that slipped past them — a webhook
// outage, an older CRD — and holds the fail-closed shape: Reconcile
// errors, nothing is created, and no pod is ever shaped by a config the
// renderer does not support. A fake client stands in for the plane so the
// invalid Member exists without the API server's own validation.
func TestReconcileFailsClosedOnInvalidEffectiveConfig(t *testing.T) {
	ctx := context.Background()
	member := &memberv1alpha1.Member{
		ObjectMeta: metav1.ObjectMeta{Name: invalidConfigMemberName, Namespace: testNamespace, UID: "uid-invalid-cfg"},
		Spec: memberv1alpha1.MemberSpec{
			QuorumName: fixtureQuorum,
			MemberName: invalidConfigMemberName,
			Image:      fixtureImage,
			TLS:        memberv1alpha1.MemberTLS{CASecretName: "invalid-ca", CertSecretName: invalidConfigMemberName + "-tls"},
			// The heartbeat without its election timeout: the pairing the
			// CRD states in CEL and the webhook both reject.
			EffectiveConfig: &memberv1alpha1.MemberEffectiveConfig{HeartbeatIntervalMillis: 500},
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
		NamespacedName: types.NamespacedName{Namespace: testNamespace, Name: invalidConfigMemberName},
	})
	if err == nil {
		t.Fatal("expected reconcile to fail closed on an invalid effectiveConfig, got success")
	}
	if !strings.Contains(err.Error(), "spec.effectiveConfig") {
		t.Errorf("reconcile error %q does not name spec.effectiveConfig", err)
	}

	// Nothing was created: no Service, PVC, ConfigMap or Pod.
	list := func(objs client.ObjectList) int {
		if err := c.List(ctx, objs); err != nil {
			t.Fatal(err)
		}
		switch typed := objs.(type) {
		case *corev1.ServiceList:
			return len(typed.Items)
		case *corev1.PersistentVolumeClaimList:
			return len(typed.Items)
		case *corev1.ConfigMapList:
			return len(typed.Items)
		case *corev1.PodList:
			return len(typed.Items)
		}
		return -1
	}
	for _, objs := range []client.ObjectList{
		&corev1.ServiceList{}, &corev1.PersistentVolumeClaimList{}, &corev1.ConfigMapList{}, &corev1.PodList{},
	} {
		if n := list(objs); n != 0 {
			t.Errorf("children were created despite the invalid config (%T): %d", objs, n)
		}
	}
}

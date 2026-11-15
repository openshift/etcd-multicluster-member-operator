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
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var _ = Describe("retained claim sweep", func() {
	ctx := context.Background()

	// retainedClaim builds what the finalizer's retention path leaves
	// behind: a claim with the retention annotations and no owner.
	retainedClaim := func(name, retainedFor string, retainedAt time.Time) *corev1.PersistentVolumeClaim {
		return &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: testNamespace,
				Annotations: map[string]string{
					annRetainedFor: retainedFor,
					annRetainedAt:  retainedAt.UTC().Format(time.RFC3339),
				},
			},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
				},
			},
		}
	}
	claimGone := func(name string) bool {
		var claim corev1.PersistentVolumeClaim
		err := k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: name}, &claim)
		return apierrors.IsNotFound(err) || !claim.DeletionTimestamp.IsZero()
	}

	It("deletes an unadopted claim past its grace and spares the rest", func() {
		aged := retainedClaim("sweep-aged-data", testNamespace+"/sweep-gone", time.Now().Add(-2*time.Hour))
		fresh := retainedClaim("sweep-fresh-data", testNamespace+"/sweep-fresh", time.Now())
		Expect(k8sClient.Create(ctx, aged)).To(Succeed())
		Expect(k8sClient.Create(ctx, fresh)).To(Succeed())
		DeferCleanup(func() {
			_ = k8sClient.Delete(ctx, aged)
			_ = k8sClient.Delete(ctx, fresh)
		})

		// A claim whose Member exists — the successor, or a predecessor
		// whose finalizer has not run yet — is never the sweep's to take.
		live := retainedClaim("sweep-live-data", testNamespace+"/sweep-live", time.Now().Add(-2*time.Hour))
		Expect(k8sClient.Create(ctx, live)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, live) })
		m := fixtureMember("new")
		m.Name, m.Namespace, m.Spec.MemberName = "sweep-live", testNamespace, "sweep-live"
		m.ResourceVersion = ""
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, m) })

		sweep := &RetainedClaimSweep{Client: k8sClient, OperatorNamespace: testNamespace}
		sweep.sweep(ctx)

		Expect(claimGone("sweep-aged-data")).To(BeTrue(),
			"an unadopted claim past its grace period is deleted")
		Expect(claimGone("sweep-fresh-data")).To(BeFalse(),
			"a claim inside its grace period is spared")
		Expect(claimGone("sweep-live-data")).To(BeFalse(),
			"a claim whose Member still exists is spared")

		By("recording the deletion as an event in the operator's namespace")
		var events corev1.EventList
		Expect(k8sClient.List(ctx, &events, client.InNamespace(testNamespace))).To(Succeed())
		var sweepEvents []corev1.Event
		for _, e := range events.Items {
			if e.Reason == "RetainedClaimDeleted" {
				sweepEvents = append(sweepEvents, e)
			}
		}
		Expect(sweepEvents).To(HaveLen(1), "exactly one claim was collected")
		Expect(sweepEvents[0].InvolvedObject.Kind).To(Equal("PersistentVolumeClaim"))
		Expect(sweepEvents[0].InvolvedObject.Name).To(Equal("sweep-aged-data"))
		Expect(sweepEvents[0].InvolvedObject.Namespace).To(Equal(testNamespace))
		Expect(sweepEvents[0].Message).To(ContainSubstring("sweep-gone"))
	})

	It("collects a claim whose retained-at is unparseable", func() {
		marked := retainedClaim("sweep-marked-data", testNamespace+"/sweep-gone-too", time.Now())
		marked.Annotations[annRetainedAt] = "not-a-time"
		Expect(k8sClient.Create(ctx, marked)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, marked) })

		sweep := &RetainedClaimSweep{Client: k8sClient, OperatorNamespace: testNamespace}
		sweep.sweep(ctx)

		Expect(claimGone("sweep-marked-data")).To(BeTrue(),
			"an unparseable retained-at is not younger than the grace period")
	})
})

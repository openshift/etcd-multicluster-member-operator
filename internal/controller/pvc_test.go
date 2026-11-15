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
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
)

const testNamespace = "default"

var _ = Describe("member volume claims", func() {
	ctx := context.Background()

	newPVCBackedMember := func(name string) *memberv1alpha1.Member {
		m := fixturePVCBackedMember("new")
		m.Name, m.Namespace, m.Spec.MemberName = name, testNamespace, name
		m.ResourceVersion = ""
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		return m
	}
	rec := func() *MemberReconciler {
		return &MemberReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(),
			APIReader: k8sClient, CleanupNamespace: testNamespace,
		}
	}
	reconcileOnce := func(m *memberv1alpha1.Member) reconcile.Result {
		res, err := rec().Reconcile(ctx, reconcile.Request{NamespacedName: keyOf(m)})
		Expect(err).NotTo(HaveOccurred())
		return res
	}
	getClaim := func(namespace, name string) (*corev1.PersistentVolumeClaim, error) {
		var pvc corev1.PersistentVolumeClaim
		err := k8sClient.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &pvc)
		return &pvc, err
	}
	cleanup := func(m *memberv1alpha1.Member) {
		_ = k8sClient.Delete(ctx, m)
		_ = k8sClient.Delete(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: m.Namespace, Name: m.Spec.MemberName}})
		_ = k8sClient.Delete(ctx, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: m.Namespace, Name: m.Spec.MemberName}})
		for _, tmpl := range m.Spec.VolumeClaimTemplates {
			_ = k8sClient.Delete(ctx, &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Namespace: m.Namespace, Name: pvcName(m, tmpl.Name)},
			})
		}
	}

	It("creates one claim per template, named <member>-<claim>, owned by the Member", func() {
		m := newPVCBackedMember("pvc-ensure")
		DeferCleanup(func() { cleanup(m) })

		Expect(rec().ensurePVCs(ctx, m)).To(Succeed())

		pvc, err := getClaim(m.Namespace, "pvc-ensure-data")
		Expect(err).NotTo(HaveOccurred(), "the claim name follows the statefulset convention")
		Expect(pvc.Labels).To(Equal(memberLabels(m)))
		Expect(pvc.Spec.AccessModes).To(Equal([]corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}))
		Expect(pvc.Spec.StorageClassName).To(Equal(new("etcd-gp3")))
		Expect(pvc.Spec.Resources.Requests).To(HaveKeyWithValue(corev1.ResourceStorage, resource.MustParse("8Gi")))

		Expect(pvc.OwnerReferences).To(HaveLen(1))
		owner := pvc.OwnerReferences[0]
		Expect(owner.Name).To(Equal(m.Name))
		Expect(owner.UID).To(Equal(m.UID))
		Expect(owner.Kind).To(Equal("Member"))
		Expect(owner.Controller).NotTo(BeNil())
		Expect(*owner.Controller).To(BeTrue(), "the claim is garbage-collected with its member")
	})

	It("is idempotent and never mutates an existing claim's spec", func() {
		m := newPVCBackedMember("pvc-noop")
		DeferCleanup(func() { cleanup(m) })

		existing := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc-noop-data", Namespace: m.Namespace},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
				},
			},
		}
		Expect(k8sClient.Create(ctx, existing)).To(Succeed())

		Expect(rec().ensurePVCs(ctx, m)).To(Succeed())
		Expect(rec().ensurePVCs(ctx, m)).To(Succeed())

		pvc, err := getClaim(m.Namespace, "pvc-noop-data")
		Expect(err).NotTo(HaveOccurred())
		Expect(pvc.UID).To(Equal(existing.UID), "the existing claim is adopted, not replaced")
		Expect(pvc.Spec.Resources.Requests).To(HaveKeyWithValue(corev1.ResourceStorage, resource.MustParse("1Gi")),
			"a claim that may already hold data is never resized or rewritten")
	})

	It("adopts a claim retained for this member and clears the annotations", func() {
		m := newPVCBackedMember("pvc-adopt")
		DeferCleanup(func() { cleanup(m) })

		// What the predecessor's finalizer left behind: a claim with the
		// retention annotations, no owner references and a spec of its own.
		retained := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pvc-adopt-data",
				Namespace: m.Namespace,
				Annotations: map[string]string{
					annRetainedFor: m.Namespace + "/" + m.Name,
					annRetainedAt:  time.Now().UTC().Add(-time.Hour).Format(time.RFC3339),
				},
			},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
				},
			},
		}
		Expect(k8sClient.Create(ctx, retained)).To(Succeed())

		Expect(rec().ensurePVCs(ctx, m)).To(Succeed())

		pvc, err := getClaim(m.Namespace, "pvc-adopt-data")
		Expect(err).NotTo(HaveOccurred())
		Expect(pvc.UID).To(Equal(retained.UID), "the retained claim is adopted, not replaced")
		Expect(pvc.Spec.Resources.Requests).To(HaveKeyWithValue(corev1.ResourceStorage, resource.MustParse("1Gi")),
			"adoption touches metadata only, never the spec that holds the data")
		Expect(pvc.Annotations).NotTo(HaveKey(annRetainedFor), "adoption clears the retention marker")
		Expect(pvc.Annotations).NotTo(HaveKey(annRetainedAt))
		Expect(pvc.OwnerReferences).To(HaveLen(1))
		owner := pvc.OwnerReferences[0]
		Expect(owner.Name).To(Equal(m.Name))
		Expect(owner.UID).To(Equal(m.UID))
		Expect(owner.Kind).To(Equal("Member"))
		Expect(owner.Controller).NotTo(BeNil())
		Expect(*owner.Controller).To(BeTrue(), "the successor owns the claim it adopted")
	})

	It("leaves a claim retained for another member alone", func() {
		m := newPVCBackedMember("pvc-foreign")
		DeferCleanup(func() { cleanup(m) })

		foreign := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pvc-foreign-data",
				Namespace: m.Namespace,
				Annotations: map[string]string{
					annRetainedFor: m.Namespace + "/someone-else",
					annRetainedAt:  time.Now().UTC().Format(time.RFC3339),
				},
			},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
				},
			},
		}
		Expect(k8sClient.Create(ctx, foreign)).To(Succeed())

		Expect(rec().ensurePVCs(ctx, m)).To(Succeed())
		Expect(rec().ensurePVCs(ctx, m)).To(Succeed(), "idempotent: the claim is never adopted")

		pvc, err := getClaim(m.Namespace, "pvc-foreign-data")
		Expect(err).NotTo(HaveOccurred())
		Expect(pvc.UID).To(Equal(foreign.UID))
		Expect(pvc.OwnerReferences).To(BeEmpty(), "a claim retained for another identity is not adopted")
		Expect(pvc.Annotations).To(HaveKey(annRetainedFor))
	})

	It("bounds the claim template list at two entries", func() {
		m := fixturePVCBackedMember("new")
		m.Name, m.Namespace, m.Spec.MemberName = "pvc-three", testNamespace, "pvc-three"
		m.ResourceVersion = ""
		for _, name := range []string{"one", "two"} {
			tmpl := dataClaimTemplate()
			tmpl.Name = name
			m.Spec.VolumeClaimTemplates = append(m.Spec.VolumeClaimTemplates, tmpl)
		}

		err := k8sClient.Create(ctx, m)
		Expect(err).To(HaveOccurred(), "three claims exceed the reserved data+wal shape")
		Expect(err.Error()).To(ContainSubstring("must have at most 2 items"))
	})

	It("ensures the claim before the pod renders the member on it", func() {
		m := newPVCBackedMember("pvc-reconcile")
		DeferCleanup(func() { cleanup(m) })

		reconcileOnce(m)

		_, err := getClaim(m.Namespace, "pvc-reconcile-data")
		Expect(err).NotTo(HaveOccurred(), "the reconcile must create the claim")

		var pod corev1.Pod
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: m.Namespace, Name: m.Spec.MemberName}, &pod)).To(Succeed())
		data := podVolume(&pod, dataClaimName)
		Expect(data).NotTo(BeNil())
		Expect(data.HostPath).To(BeNil())
		Expect(data.PersistentVolumeClaim).NotTo(BeNil())
		Expect(data.PersistentVolumeClaim.ClaimName).To(Equal("pvc-reconcile-data"))
		Expect(pod.Spec.NodeSelector).To(BeEmpty(), "a PVC-backed member is not node-pinned")
	})
})

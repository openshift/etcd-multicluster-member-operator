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
	"errors"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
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
			APIReader: k8sClient,
		}
	}
	reconcileOnce := func(m *memberv1alpha1.Member) reconcile.Result {
		res, err := rec().Reconcile(ctx, reconcile.Request{NamespacedName: keyOf(m)})
		Expect(err).NotTo(HaveOccurred())
		return res
	}
	ensure := func(m *memberv1alpha1.Member) string {
		uid, err := rec().ensurePVCs(ctx, m)
		Expect(err).NotTo(HaveOccurred())
		return uid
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

		Expect(ensure(m)).To(BeEmpty(), "a fresh claim was retained by no one")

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

		ensure(m)
		ensure(m)

		pvc, err := getClaim(m.Namespace, "pvc-noop-data")
		Expect(err).NotTo(HaveOccurred())
		Expect(pvc.UID).To(Equal(existing.UID), "the existing claim is adopted, not replaced")
		Expect(pvc.Spec.Resources.Requests).To(HaveKeyWithValue(corev1.ResourceStorage, resource.MustParse("1Gi")),
			"a claim that may already hold data is never resized or rewritten")
	})

	It("adopts a claim retained for this member and keeps its annotations until the pod exists", func() {
		m := newPVCBackedMember("pvc-adopt")
		DeferCleanup(func() { cleanup(m) })

		// What the predecessor's finalizer left behind: a claim with the
		// retention annotations, no owner references and a spec of its own.
		retained := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pvc-adopt-data",
				Namespace: m.Namespace,
				Annotations: map[string]string{
					annRetainedFor:     m.Namespace + "/" + m.Name,
					annRetainedAt:      time.Now().UTC().Add(-time.Hour).Format(time.RFC3339),
					annRetainedFromUID: fixturePredecessorUID,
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

		Expect(ensure(m)).To(Equal(fixturePredecessorUID), "the retaining Member's UID comes back for the pod (#56)")
		Expect(ensure(m)).To(Equal(fixturePredecessorUID), "idempotent: a second pass still reports it")

		pvc, err := getClaim(m.Namespace, "pvc-adopt-data")
		Expect(err).NotTo(HaveOccurred())
		Expect(pvc.UID).To(Equal(retained.UID), "the retained claim is adopted, not replaced")
		Expect(pvc.Spec.Resources.Requests).To(HaveKeyWithValue(corev1.ResourceStorage, resource.MustParse("1Gi")),
			"adoption touches metadata only, never the spec that holds the data")
		Expect(pvc.Annotations).To(HaveKey(annRetainedFor),
			"the retention annotations outlive adoption until the pod exists (#56)")
		Expect(pvc.Annotations).To(HaveKey(annRetainedAt))
		Expect(pvc.Annotations).To(HaveKeyWithValue(annRetainedFromUID, fixturePredecessorUID))
		Expect(pvc.OwnerReferences).To(HaveLen(1))
		owner := pvc.OwnerReferences[0]
		Expect(owner.Name).To(Equal(m.Name))
		Expect(owner.UID).To(Equal(m.UID))
		Expect(owner.Kind).To(Equal("Member"))
		Expect(owner.Controller).NotTo(BeNil())
		Expect(*owner.Controller).To(BeTrue(), "the successor owns the claim it adopted")

		By("clearing all three retention annotations once the pod exists")
		Expect(rec().clearRetainedPVCAnnotations(ctx, m)).To(Succeed())
		pvc, err = getClaim(m.Namespace, "pvc-adopt-data")
		Expect(err).NotTo(HaveOccurred())
		Expect(pvc.Annotations).NotTo(HaveKey(annRetainedFor))
		Expect(pvc.Annotations).NotTo(HaveKey(annRetainedAt))
		Expect(pvc.Annotations).NotTo(HaveKey(annRetainedFromUID))
		Expect(metav1.IsControlledBy(pvc, m)).To(BeTrue(), "clearing leaves the owner reference")
		Expect(ensure(m)).To(BeEmpty(), "an adopted, cleared claim reports no retained UID")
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

		Expect(ensure(m)).To(BeEmpty())
		Expect(ensure(m)).To(BeEmpty(), "idempotent: the claim is never adopted")
		Expect(rec().clearRetainedPVCAnnotations(ctx, m)).To(Succeed())

		pvc, err := getClaim(m.Namespace, "pvc-foreign-data")
		Expect(err).NotTo(HaveOccurred())
		Expect(pvc.UID).To(Equal(foreign.UID))
		Expect(pvc.OwnerReferences).To(BeEmpty(), "a claim retained for another identity is not adopted")
		Expect(pvc.Annotations).To(HaveKey(annRetainedFor), "another identity's retention is not ours to clear")
		Expect(pvc.Annotations).To(HaveKey(annRetainedAt))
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

	It("carries the retained-from UID through a failed pod create and clears it once the pod exists (#56)", func() {
		// A successor recreated WITHOUT the replaced-from annotation — the
		// #56 window — on a claim its predecessor retained.
		m := newPVCBackedMember("pvc-crash")
		DeferCleanup(func() { cleanup(m) })
		retained := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pvc-crash-data",
				Namespace: m.Namespace,
				Annotations: map[string]string{
					annRetainedFor:     m.Namespace + "/" + m.Name,
					annRetainedAt:      time.Now().UTC().Format(time.RFC3339),
					annRetainedFromUID: fixturePredecessorUID,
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
		Expect(m.Annotations).NotTo(HaveKey(memberv1alpha1.AnnotationReplacedFrom))

		podKey := types.NamespacedName{Namespace: m.Namespace, Name: m.Spec.MemberName}
		reconcileWith := func(f *faultClient) error {
			r := rec()
			f.Client = k8sClient
			r.Client = f
			_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: keyOf(m)})
			return err
		}
		retentionAnnotations := func() map[string]string {
			pvc, err := getClaim(m.Namespace, "pvc-crash-data")
			Expect(err).NotTo(HaveOccurred())
			out := map[string]string{}
			for _, k := range []string{annRetainedFor, annRetainedAt, annRetainedFromUID} {
				if v, ok := pvc.Annotations[k]; ok {
					out[k] = v
				}
			}
			return out
		}

		By("failing the pod create: the claim is adopted but keeps the retained-from UID")
		Expect(reconcileWith(&faultClient{failPodCreate: true})).To(MatchError(ContainSubstring("injected")))
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, podKey, &corev1.Pod{}))).To(BeTrue())
		pvc, err := getClaim(m.Namespace, "pvc-crash-data")
		Expect(err).NotTo(HaveOccurred())
		Expect(pvc.UID).To(Equal(retained.UID))
		Expect(metav1.IsControlledBy(pvc, m)).To(BeTrue(), "the successor owns the claim at once")
		Expect(retentionAnnotations()).To(HaveKeyWithValue(annRetainedFromUID, fixturePredecessorUID))
		Expect(retentionAnnotations()).To(HaveLen(3))

		By("creating the pod but failing the clear: the pod carries the UID, the claim still does too")
		Expect(reconcileWith(&faultClient{failPVCPatch: true})).To(MatchError(ContainSubstring("injected")))
		var pod corev1.Pod
		Expect(k8sClient.Get(ctx, podKey, &pod)).To(Succeed())
		Expect(pod.Annotations).To(HaveKeyWithValue(memberv1alpha1.AnnotationReplacedFrom, fixturePredecessorUID),
			"the pod falls back to the retained claim's UID")
		Expect(retentionAnnotations()).To(HaveLen(3))

		By("clearing the retention annotations on the next pass, now that the pod exists")
		Expect(reconcileWith(&faultClient{})).To(Succeed())
		Expect(retentionAnnotations()).To(BeEmpty())
		pvc, err = getClaim(m.Namespace, "pvc-crash-data")
		Expect(err).NotTo(HaveOccurred())
		Expect(metav1.IsControlledBy(pvc, m)).To(BeTrue())
		Expect(k8sClient.Get(ctx, podKey, &pod)).To(Succeed())
		Expect(pod.Annotations).To(HaveKeyWithValue(memberv1alpha1.AnnotationReplacedFrom, fixturePredecessorUID))
	})

	It("clears the retention annotations in the same pass that creates the pod", func() {
		m := newPVCBackedMember("pvc-oneshot")
		DeferCleanup(func() { cleanup(m) })
		Expect(k8sClient.Create(ctx, &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pvc-oneshot-data",
				Namespace: m.Namespace,
				Annotations: map[string]string{
					annRetainedFor:     m.Namespace + "/" + m.Name,
					annRetainedAt:      time.Now().UTC().Format(time.RFC3339),
					annRetainedFromUID: fixturePredecessorUID,
				},
			},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
				},
			},
		})).To(Succeed())

		reconcileOnce(m)

		var pod corev1.Pod
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: m.Namespace, Name: m.Spec.MemberName}, &pod)).To(Succeed())
		Expect(pod.Annotations).To(HaveKeyWithValue(memberv1alpha1.AnnotationReplacedFrom, fixturePredecessorUID))
		pvc, err := getClaim(m.Namespace, "pvc-oneshot-data")
		Expect(err).NotTo(HaveOccurred())
		Expect(pvc.Annotations).NotTo(HaveKey(annRetainedFor))
		Expect(pvc.Annotations).NotTo(HaveKey(annRetainedAt))
		Expect(pvc.Annotations).NotTo(HaveKey(annRetainedFromUID))
		Expect(metav1.IsControlledBy(pvc, m)).To(BeTrue())
	})
})

// faultClient injects failures into the reconciler's writes: a failed pod
// create, or failed claim patches, so a test can stop a pass at exactly the
// point a crash would.
type faultClient struct {
	client.Client
	failPodCreate bool
	failPVCPatch  bool
}

func (f *faultClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if _, ok := obj.(*corev1.Pod); ok && f.failPodCreate {
		return errors.New("injected pod create failure")
	}
	return f.Client.Create(ctx, obj, opts...)
}

func (f *faultClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if _, ok := obj.(*corev1.PersistentVolumeClaim); ok && f.failPVCPatch {
		return errors.New("injected claim patch failure")
	}
	return f.Client.Patch(ctx, obj, patch, opts...)
}

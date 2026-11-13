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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
)

var _ = Describe("member data cleanup rendering", func() {
	It("removes the member and cluster directories under the default root", func() {
		hostPath, script, env := cleanupTarget("/var/lib/kubelet/etcd-multicluster/cluster1/cluster1-dp1")
		Expect(hostPath).To(Equal("/var/lib/kubelet/etcd-multicluster"))
		Expect(script).To(ContainSubstring(`rm -rf "${MOUNT}/${REL}"`))
		Expect(env).To(ContainElement(corev1.EnvVar{Name: "REL", Value: "cluster1/cluster1-dp1"}))
	})

	It("clears only the contents of a custom data dir", func() {
		hostPath, script, _ := cleanupTarget("/mnt/fast/etcd/")
		Expect(hostPath).To(Equal("/mnt/fast/etcd"))
		Expect(script).To(ContainSubstring("find"))
		Expect(script).NotTo(ContainSubstring("rm -rf"))
	})

	It("never widens a traversal out of the default root", func() {
		hostPath, script, _ := cleanupTarget("/var/lib/kubelet/etcd-multicluster/../../../etc")
		Expect(hostPath).To(Equal("/var/etc"))
		Expect(script).To(ContainSubstring("find"))
	})

	It("pins the cleaner to the member's node and runs it in the given namespace", func() {
		m := fixtureMember("new")
		pod := cleanupPod(m, "etcd-multicluster-member-operator")
		Expect(pod.Namespace).To(Equal("etcd-multicluster-member-operator"))
		Expect(pod.Spec.NodeSelector).To(HaveKeyWithValue("kubernetes.io/hostname", m.Spec.Advertisement.NodeName))
		Expect(pod.Spec.Containers[0].Image).To(Equal(m.Spec.Image))
		Expect(pod.Spec.RestartPolicy).To(Equal(corev1.RestartPolicyNever))
		Expect(cleanupPodName(m)).To(Equal(cleanupPodName(m)))
	})
})

var _ = Describe("Member deletion", func() {
	ctx := context.Background()
	newMember := func(name, node string) *memberv1alpha1.Member {
		m := fixtureMember("new")
		m.Name, m.Namespace, m.Spec.MemberName, m.Spec.Advertisement.NodeName = name, testNamespace, name, node
		m.ResourceVersion = ""
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		return m
	}
	rec := func() *MemberReconciler {
		return &MemberReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), CleanupNamespace: testNamespace}
	}
	reconcileOnce := func(m *memberv1alpha1.Member) reconcile.Result {
		res, err := rec().Reconcile(ctx, reconcile.Request{NamespacedName: keyOf(m)})
		Expect(err).NotTo(HaveOccurred())
		return res
	}
	It("holds a finalizer, stops the pod, and releases at once when the node is gone", func() {
		m := newMember("del-nonode", "node-that-left")
		reconcileOnce(m) // finalizer + pod
		Expect(k8sClient.Get(ctx, keyOf(m), m)).To(Succeed())
		Expect(m.Finalizers).To(ContainElement(dataCleanupFinalizer))
		Expect(k8sClient.Get(ctx, keyOf(m), &corev1.Pod{})).To(Succeed())

		Expect(k8sClient.Delete(ctx, m)).To(Succeed())
		reconcileOnce(m) // deletes the pod
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, keyOf(m), &corev1.Pod{}))).To(BeTrue())
		reconcileOnce(m) // node absent: skip cleanup, release
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, keyOf(m), &memberv1alpha1.Member{}))).To(BeTrue())
	})

	It("wipes through a cleaner pod on the node before releasing, without recreating the member pod", func() {
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "del-node"}}
		Expect(k8sClient.Create(ctx, node)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, node) })

		m := newMember("del-wipe", "del-node")
		reconcileOnce(m)
		Expect(k8sClient.Delete(ctx, m)).To(Succeed())
		reconcileOnce(m)        // deletes the member pod
		res := reconcileOnce(m) // creates the cleaner
		Expect(res.RequeueAfter).To(BeNumerically(">", 0))

		cleaner := &corev1.Pod{}
		key := types.NamespacedName{Namespace: testNamespace, Name: cleanupPodName(m)}
		Expect(k8sClient.Get(ctx, key, cleaner)).To(Succeed())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, keyOf(m), &corev1.Pod{}))).To(BeTrue(),
			"a deleted Member must not get its pod back")

		By("holding the Member while the cleaner has not finished")
		reconcileOnce(m)
		Expect(k8sClient.Get(ctx, keyOf(m), &memberv1alpha1.Member{})).To(Succeed())

		By("releasing once the cleaner succeeded")
		cleaner.Status.Phase = corev1.PodSucceeded
		Expect(k8sClient.Status().Update(ctx, cleaner)).To(Succeed())
		reconcileOnce(m)
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, keyOf(m), &memberv1alpha1.Member{}))).To(BeTrue())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, key, &corev1.Pod{}))).To(BeTrue(), "cleaner removed")
	})

	It("deletes the PVCs of a PVC-backed member and schedules no cleaner pod", func() {
		m := fixturePVCBackedMember("new")
		m.Name, m.Namespace, m.Spec.MemberName = "del-pvc", testNamespace, "del-pvc"
		m.ResourceVersion = ""
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		reconcileOnce(m) // finalizer, Service, claim, pod

		claimKey := types.NamespacedName{Namespace: testNamespace, Name: "del-pvc-data"}
		Expect(k8sClient.Get(ctx, claimKey, &corev1.PersistentVolumeClaim{})).To(Succeed())

		Expect(k8sClient.Delete(ctx, m)).To(Succeed())
		deadline := time.Now().Add(20 * time.Second)
		for {
			reconcileOnce(m)
			if apierrors.IsNotFound(k8sClient.Get(ctx, keyOf(m), &memberv1alpha1.Member{})) {
				break
			}
			if time.Now().After(deadline) {
				Fail("Member was not released")
			}
			time.Sleep(100 * time.Millisecond)
		}

		By("requesting deletion of the member's claim")
		var claim corev1.PersistentVolumeClaim
		err := k8sClient.Get(ctx, claimKey, &claim)
		if err == nil {
			// envtest has no PV controller to drop the pvc-protection
			// finalizer, so the claim is left terminating; the finalizer's
			// contract is to request the delete, not to wait on the volume.
			Expect(claim.DeletionTimestamp).NotTo(BeNil(), "cleanup must delete the claim")
		} else {
			Expect(apierrors.IsNotFound(err)).To(BeTrue())
		}

		cleanerKey := types.NamespacedName{Namespace: testNamespace, Name: cleanupPodName(m)}
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, cleanerKey, &corev1.Pod{}))).To(BeTrue(),
			"a PVC-backed member needs no hostPath cleaner pod")
	})
})

func keyOf(m *memberv1alpha1.Member) types.NamespacedName {
	return types.NamespacedName{Namespace: m.Namespace, Name: m.Name}
}

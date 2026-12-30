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
	"testing"

	corev1 "k8s.io/api/core/v1"

	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

// The admission round trip of the applied-configuration proof (#15 RM).
//
// On a real plane (the kind-dp1 admission dry-run) the API server's
// ServiceAccount plugin projects the service-account token volume and its
// mount into a member pod that has not opted out, and the kubelet-visible
// defaulting fills in pull policies, termination-log paths, probe
// thresholds, source defaultModes and fieldRef apiVersions. None of it is
// the operator's render, none of it may block the structural half of the
// proof — and none of it may be confused with a tampered pod, either.
// envtest disables the plugin, so the injection is replayed here exactly
// as the API server persisted it.

// fixtureKubeAPIAccess is the volume name the replayed admission gives
// the injected projection; the plugin picks a random suffix after
// kubeAPIAccessPrefix on a real plane, and the matching recognizes the
// prefix, never this exact name.
const fixtureKubeAPIAccess = "kube-api-access-5k4j4"

// tunedFixture is a member opted into the baseline effective
// configuration: the render that opts out of the service-account token.
func tunedFixture() *memberv1alpha1.Member {
	m := fixtureMember("new")
	m.Spec.EffectiveConfig = &memberv1alpha1.MemberEffectiveConfig{}
	return m
}

// admitted copies a freshly rendered pod as a real API server returns it
// from create: the kubelet-visible defaulting, and — when injectToken is
// set — the ServiceAccount admission plugin's projected credential volume
// and its read-only mount in every container.
func admitted(pod *corev1.Pod, injectToken bool) *corev1.Pod {
	out := pod.DeepCopy()
	for i := range out.Spec.Containers {
		c := &out.Spec.Containers[i]
		c.ImagePullPolicy = corev1.PullIfNotPresent
		c.TerminationMessagePath = "/dev/termination-log"
		for j := range c.Env {
			if c.Env[j].ValueFrom != nil && c.Env[j].ValueFrom.FieldRef != nil {
				c.Env[j].ValueFrom.FieldRef.APIVersion = "v1"
			}
		}
		if c.ReadinessProbe != nil {
			c.ReadinessProbe.SuccessThreshold = 1
			c.ReadinessProbe.FailureThreshold = 3
		}
	}
	mode := int32(420)
	for i := range out.Spec.Volumes {
		v := &out.Spec.Volumes[i]
		switch {
		case v.Secret != nil:
			v.Secret.DefaultMode = &mode
		case v.ConfigMap != nil:
			v.ConfigMap.DefaultMode = &mode
		}
	}
	if injectToken {
		expiration := int64(3600)
		out.Spec.Volumes = append(out.Spec.Volumes, corev1.Volume{
			Name: fixtureKubeAPIAccess,
			VolumeSource: corev1.VolumeSource{
				Projected: &corev1.ProjectedVolumeSource{
					DefaultMode: &mode,
					Sources: []corev1.VolumeProjection{
						{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{
							Path: "token", ExpirationSeconds: &expiration}},
						{ConfigMap: &corev1.ConfigMapProjection{
							LocalObjectReference: corev1.LocalObjectReference{Name: "kube-root-ca.crt"},
							Items:                []corev1.KeyToPath{{Key: "ca.crt", Path: "ca.crt"}}}},
						{DownwardAPI: &corev1.DownwardAPIProjection{
							Items: []corev1.DownwardAPIVolumeFile{{
								FieldRef: &corev1.ObjectFieldSelector{
									APIVersion: "v1", FieldPath: "metadata.namespace"},
								Path: "namespace"}}}},
					},
				},
			},
		})
		for i := range out.Spec.Containers {
			out.Spec.Containers[i].VolumeMounts = append(out.Spec.Containers[i].VolumeMounts,
				corev1.VolumeMount{
					Name: fixtureKubeAPIAccess, MountPath: serviceAccountMountPath, ReadOnly: true,
				})
		}
	}
	return out
}

// TestAdmittedPodMatchesRender is the round trip: a realistically
// admitted live pod — with and without the standard projection — still
// matches its render, so attestation is not blocked by benign
// kube-apiserver defaulting.
func TestAdmittedPodMatchesRender(t *testing.T) {
	tuned := memberPod(tunedFixture(), true, fixtureClientNodePort, "")
	if tuned.Spec.AutomountServiceAccountToken == nil || *tuned.Spec.AutomountServiceAccountToken {
		t.Fatal("tuned render must opt out of the service-account token; fix the fixture")
	}
	if !renderedPodMatchesRender(admitted(tuned, false), tuned) {
		t.Error("an admitted tuned pod (defaulting only, the opt-out held) must match its render")
	}

	legacy := memberPod(fixtureMember("new"), true, fixtureClientNodePort, "")
	if legacy.Spec.AutomountServiceAccountToken != nil {
		t.Fatal("legacy render must not opt out; its digest is pinned golden")
	}
	if !renderedPodMatchesRender(admitted(legacy, true), legacy) {
		t.Error("an admitted legacy pod carrying the standard projection must match its render")
	}

	restoring := memberPod(fixtureRestoreMember(), true, fixtureClientNodePort, "")
	if !renderedPodMatchesRender(admitted(restoring, true), restoring) {
		t.Error("an admitted restoring pod carrying the standard projection must match its render")
	}
}

// TestAdmittedProjectionMustNotExcuseAnythingElse holds the negative side:
// the projection is excused exactly in the plugin's shape, at the plugin's
// mount path — a controlled or shadowing mount, an impostor wearing the
// reserved name, or a tampered opt-out must all fail the proof.
func TestAdmittedProjectionMustNotExcuseAnythingElse(t *testing.T) {
	legacy := memberPod(fixtureMember("new"), true, fixtureClientNodePort, "")
	injected := func() *corev1.Pod { return admitted(legacy, true) }
	cases := map[string]func(*corev1.Pod){
		"projection also shadowing the data dir": func(p *corev1.Pod) {
			p.Spec.Containers[0].VolumeMounts = append(p.Spec.Containers[0].VolumeMounts,
				corev1.VolumeMount{Name: fixtureKubeAPIAccess, MountPath: memberData})
		},
		"projection shadowing the bootstrap mount": func(p *corev1.Pod) {
			p.Spec.Containers[0].VolumeMounts = append(p.Spec.Containers[0].VolumeMounts,
				corev1.VolumeMount{Name: fixtureKubeAPIAccess, MountPath: bootstrapDir})
		},
		"projection mounted read-write": func(p *corev1.Pod) {
			for i := range p.Spec.Containers[0].VolumeMounts {
				if p.Spec.Containers[0].VolumeMounts[i].Name == fixtureKubeAPIAccess {
					p.Spec.Containers[0].VolumeMounts[i].ReadOnly = false
				}
			}
		},
		"projection mounted at an unexpected path": func(p *corev1.Pod) {
			for i := range p.Spec.Containers[0].VolumeMounts {
				if p.Spec.Containers[0].VolumeMounts[i].Name == fixtureKubeAPIAccess {
					p.Spec.Containers[0].VolumeMounts[i].MountPath = serverCert
				}
			}
		},
		"projection not mounted in the etcd container": func(p *corev1.Pod) {
			mounts := p.Spec.Containers[0].VolumeMounts[:0]
			for _, mnt := range p.Spec.Containers[0].VolumeMounts {
				if mnt.Name != fixtureKubeAPIAccess {
					mounts = append(mounts, mnt)
				}
			}
			p.Spec.Containers[0].VolumeMounts = mounts
		},
		"projected secret wearing the reserved name": func(p *corev1.Pod) {
			for i := range p.Spec.Volumes {
				if p.Spec.Volumes[i].Name != fixtureKubeAPIAccess {
					continue
				}
				p.Spec.Volumes[i].Projected.Sources = append(p.Spec.Volumes[i].Projected.Sources,
					corev1.VolumeProjection{Secret: &corev1.SecretProjection{
						LocalObjectReference: corev1.LocalObjectReference{Name: "not-the-plugin"}}})
			}
		},
		"token-less projection wearing the reserved name": func(p *corev1.Pod) {
			for i := range p.Spec.Volumes {
				if p.Spec.Volumes[i].Name != fixtureKubeAPIAccess {
					continue
				}
				p.Spec.Volumes[i].Projected.Sources = p.Spec.Volumes[i].Projected.Sources[1:]
			}
		},
		"data volume mounted at another path": func(p *corev1.Pod) {
			for i := range p.Spec.Containers[0].VolumeMounts {
				if p.Spec.Containers[0].VolumeMounts[i].Name == dataClaimName {
					p.Spec.Containers[0].VolumeMounts[i].MountPath = "/var/lib/not-the-member-data"
				}
			}
		},
		"data volume replaced by an unexpected source": func(p *corev1.Pod) {
			p.Spec.Volumes[len(p.Spec.Volumes)-2].VolumeSource = corev1.VolumeSource{
				EmptyDir: &corev1.EmptyDirVolumeSource{},
			}
		},
		"extra volume outside the plugin's shape": func(p *corev1.Pod) {
			p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{Name: "kube-api-access-6l5k5",
				VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}})
		},
		"automount decision tampered": func(p *corev1.Pod) {
			p.Spec.AutomountServiceAccountToken = new(true)
		},
	}
	for name, mutate := range cases {
		live := injected()
		mutate(live)
		if renderedPodMatchesRender(live, legacy) {
			t.Errorf("%s: the live pod must not pass the render comparison", name)
		}
	}
}

// TestAutomountOptOutIsTunedOnly pins the split itself: a tuned member's
// render opts out of the service-account token — etcd needs no API
// credentials — while a legacy member's render keeps the field nil, so
// its rendered spec, and podTemplateHash with it, stays byte for byte
// what an older operator rendered (TestLegacyRenderDigest).
func TestAutomountOptOutIsTunedOnly(t *testing.T) {
	legacy := memberPod(fixtureMember("new"), true, fixtureClientNodePort, "")
	if legacy.Spec.AutomountServiceAccountToken != nil {
		t.Error("legacy render carries a service-account automount decision; the field must stay nil")
	}
	tuned := memberPod(tunedFixture(), true, fixtureClientNodePort, "")
	if tuned.Spec.AutomountServiceAccountToken == nil || *tuned.Spec.AutomountServiceAccountToken {
		t.Error("tuned render must set automountServiceAccountToken=false")
	}
}

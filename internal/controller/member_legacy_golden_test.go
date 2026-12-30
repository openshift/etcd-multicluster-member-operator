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

	"github.com/openshift/etcd-multicluster-member-operator/pkg/effectiveconfig"
)

// The legacy render contract, pinned as fixed digests (#15).
//
// A Member with no spec.effectiveConfig must render byte for byte what a
// Member created before the field existed rendered, so a member-operator
// upgrade drifts no standing pod: the pod-template hash stored on a live
// pod still matches the freshly rendered template, no PodTemplateStale
// condition appears, and the control operator's drift roll restarts
// nothing. Matching "a handful of fields" cannot prove that — any field
// the test forgets to name can drift silently. These digests can.
//
// Provenance: the constants were taken from the pre-feature renderer at
// origin/main (830f6727c0decde81e5fa58a2c7b91c733768473), one commit
// below the #15 member change (decd3a9). The diff of
// internal/controller/member_controller.go between the two commits shows
// the entire legacy path is unchanged there: the tuning flags, requests
// and priority land only behind a nil check of spec.effectiveConfig, and
// a legacy member's empty PriorityClassName equals the zero value the
// old literal left unset, so the marshaled drift spec — and therefore
// its hash — is identical at both revisions.
//
// If one of these fails, the legacy render changed and every standing
// legacy pod will report PodTemplateStale on the next roll of this
// operator. That is never an acceptable incidental change: fix the
// renderer, or make the change a deliberate, coordinated rollout of a
// new render generation. Do not update the constant to whatever the
// code now produces.
func TestLegacyRenderDigest(t *testing.T) {
	hostPath := podTemplateHash(memberPod(fixtureMember("new"), true, fixtureClientNodePort, ""))
	if hostPath != legacyHostPathDigest {
		t.Errorf("legacy hostPath render digest is %s, want the pre-feature digest %s", hostPath, legacyHostPathDigest)
	}
	pvc := podTemplateHash(memberPod(fixturePVCBackedMember("new"), true, fixtureClientNodePort, ""))
	if pvc != legacyPVCDigest {
		t.Errorf("legacy PVC render digest is %s, want the pre-feature digest %s", pvc, legacyPVCDigest)
	}
	if hostPath == pvc {
		t.Error("the two backings must not render the same digest; the data volume is part of the spec")
	}
}

// The legacy render carries no tuning at all: every flag, request and
// priority the effective configuration would render is absent, so no
// legacy pod can ever satisfy a tuned quorum's gate by accident.
func TestLegacyRenderCarriesNoTuning(t *testing.T) {
	pod := memberPod(fixtureMember("new"), true, fixtureClientNodePort, "")
	args := pod.Spec.Containers[0].Args
	for _, arg := range effectiveconfig.Resolve(nil).EtcdArgs() {
		for _, a := range args {
			if a == arg {
				t.Errorf("legacy render carries tuning flag %q the baseline would render", arg)
			}
		}
	}
	if pod.Spec.PriorityClassName != "" {
		t.Errorf("legacy render carries priority class %q; a legacy member has none", pod.Spec.PriorityClassName)
	}
	if pod.Spec.AutomountServiceAccountToken != nil {
		t.Error("legacy render carries a service-account automount decision; the field must stay nil or the pinned digest above moves")
	}
}

// legacyHostPathDigest and legacyPVCDigest are the podTemplateHash values
// of the fixed pre-feature fixtures (see the provenance above). Fill from
// a test run; never edit to make a changed render pass.
const (
	legacyHostPathDigest = "5689589c87bb3d67"
	legacyPVCDigest      = "1dfc1b0f9e44cb44"
)

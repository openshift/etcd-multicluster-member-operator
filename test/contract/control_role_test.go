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

package contract

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	rbacv1 "k8s.io/api/rbac/v1"
	"sigs.k8s.io/yaml"
)

// controlRole parses config/rbac/control_role.yaml: the entire in-cluster
// surface the remote control operator identity gets on a data plane
// (#18, ADR-0035; #15 RM).
func controlRole(t *testing.T) *rbacv1.ClusterRole {
	t.Helper()

	doc, err := os.ReadFile(filepath.Join(repoRoot, "config", "rbac", "control_role.yaml"))
	if err != nil {
		t.Fatalf("Could not read control role: %v", err)
	}
	var role rbacv1.ClusterRole
	if err := yaml.Unmarshal(doc, &role); err != nil {
		t.Fatalf("Could not parse control role: %v", err)
	}
	if role.Name != "etcd-multicluster-control" {
		t.Errorf("Control role is named %q, want etcd-multicluster-control", role.Name)
	}
	return &role
}

// findRule returns the rules granting exactly the given resource in the
// given API group.
func findRules(role *rbacv1.ClusterRole, apiGroup, resource string) []rbacv1.PolicyRule {
	var found []rbacv1.PolicyRule
	for _, rule := range role.Rules {
		if slices.Contains(rule.APIGroups, apiGroup) && slices.Contains(rule.Resources, resource) {
			found = append(found, rule)
		}
	}
	return found
}

// TestControlRoleGrantsReadOnlyPreflights pins the #15 pre-flight grants
// the control operator needs on every selected remote plane: GET-only
// access to the PriorityClass its roll is about to depend on, and
// GET-only access to the persistent volume claims whose bound capacity a
// quota change must be checked against. They are granted to the remote
// CONTROL identity here — never to the member operator's own role, the
// member pods, or any cloud IAM — and carry no write verbs: a missing
// class or claim must block the roll before a voter is disturbed, which
// is a read, and nothing in a pre-flight ever mutates the plane.
func TestControlRoleGrantsReadOnlyPreflights(t *testing.T) {
	role := controlRole(t)

	preflights := []struct {
		apiGroup string
		resource string
	}{
		{"scheduling.k8s.io", "priorityclasses"},
		{"", "persistentvolumeclaims"},
	}
	for _, p := range preflights {
		rules := findRules(role, p.apiGroup, p.resource)
		if len(rules) != 1 {
			t.Fatalf("Control role must grant exactly one rule for %s/%s, got %d", p.apiGroup, p.resource, len(rules))
		}
		if !slices.Equal(rules[0].Verbs, []string{"get"}) {
			t.Errorf("%s/%s verbs are %v, want exactly [get]: a pre-flight never writes",
				p.apiGroup, p.resource, rules[0].Verbs)
		}
		if len(rules[0].ResourceNames) != 0 {
			t.Errorf("%s/%s is restricted to resourceNames %v; the name is member- or site-chosen, so no allowlist is possible",
				p.apiGroup, p.resource, rules[0].ResourceNames)
		}
	}
}

// TestControlRoleLeastPrivilege audits the whole provisioning contract:
// no wildcard verbs, resources or API groups anywhere (every grant names
// what it touches), and the broader read-only rules stay read-only —
// nodes are read for the zone fallback, endpointslices listed for the
// webhook probe. Anything a future change wants to widen must say so
// here first.
func TestControlRoleLeastPrivilege(t *testing.T) {
	role := controlRole(t)

	if len(role.Rules) == 0 {
		t.Fatal("Control role carries no rules")
	}
	for _, rule := range role.Rules {
		if slices.Contains(rule.APIGroups, "*") {
			t.Errorf("rule for resources %v grants the wildcard API group", rule.Resources)
		}
		if slices.Contains(rule.Resources, "*") {
			t.Errorf("rule in groups %v grants the wildcard resource", rule.APIGroups)
		}
		if slices.Contains(rule.Verbs, "*") {
			t.Errorf("rule for resources %v grants the wildcard verb", rule.Resources)
		}
	}
	for _, readOnly := range []struct{ apiGroup, resource string }{
		{"", "nodes"},
		{"discovery.k8s.io", "endpointslices"},
		{"apps", "deployments"},
	} {
		for _, rule := range findRules(role, readOnly.apiGroup, readOnly.resource) {
			for _, verb := range rule.Verbs {
				switch verb {
				case "get", "list", "watch":
				default:
					t.Errorf("%s/%s carries write verb %q; the availability probe reads only",
						readOnly.apiGroup, readOnly.resource, verb)
				}
			}
		}
	}
}

// TestControlRoleBindingBindsControlRole pins the binding contract: the
// ClusterRole this file pins is the one the Group subject — the identity
// the EKS access entry maps the data-plane administration role onto — is
// actually bound to on every plane.
func TestControlRoleBindingBindsControlRole(t *testing.T) {
	group := controlGroup(t) // fails if the binding is not shaped as the contract demands

	doc, err := os.ReadFile(filepath.Join(repoRoot, "config", "rbac", "control_role_binding.yaml"))
	if err != nil {
		t.Fatalf("Could not read control role binding: %v", err)
	}
	var binding rbacv1.ClusterRoleBinding
	if err := yaml.Unmarshal(doc, &binding); err != nil {
		t.Fatalf("Could not parse control role binding: %v", err)
	}
	if binding.RoleRef.Kind != "ClusterRole" || binding.RoleRef.Name != "etcd-multicluster-control" {
		t.Errorf("binding roleRef is %s %s, want the ClusterRole etcd-multicluster-control",
			binding.RoleRef.Kind, binding.RoleRef.Name)
	}
	if len(binding.Subjects) != 1 || binding.Subjects[0].Kind != rbacv1.GroupKind || binding.Subjects[0].Name != group {
		t.Errorf("binding subjects are %v, want exactly the Group %s", binding.Subjects, group)
	}
	// The role the binding names is the role this suite pins.
	role := controlRole(t)
	if role.Name != binding.RoleRef.Name {
		t.Errorf("control role is named %s but the binding references %s", role.Name, binding.RoleRef.Name)
	}
}

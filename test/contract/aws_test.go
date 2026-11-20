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
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	rbacv1 "k8s.io/api/rbac/v1"
	"sigs.k8s.io/yaml"
)

// repoRoot is the repository root, relative to this package's directory.
const repoRoot = "../.."

// accessEntry mirrors the field names of config/aws/access-entry.json.tpl.
type accessEntry struct {
	ClusterName      string   `json:"clusterName"`
	PrincipalArn     string   `json:"principalArn"`
	Type             string   `json:"type"`
	Username         string   `json:"username"`
	KubernetesGroups []string `json:"kubernetesGroups"`
}

// controlGroup returns the single Group subject of the control
// ClusterRoleBinding: the group the EKS access entry must map the
// data-plane administration role onto.
func controlGroup(t *testing.T) string {
	t.Helper()

	doc, err := os.ReadFile(filepath.Join(repoRoot, "config", "rbac", "control_role_binding.yaml"))
	if err != nil {
		t.Fatalf("Could not read control role binding: %v", err)
	}
	var binding rbacv1.ClusterRoleBinding
	if err := yaml.Unmarshal(doc, &binding); err != nil {
		t.Fatalf("Could not parse control role binding: %v", err)
	}

	var groups []string
	for _, subject := range binding.Subjects {
		if subject.Kind == rbacv1.GroupKind {
			groups = append(groups, subject.Name)
		}
	}
	if len(groups) != 1 {
		t.Fatalf("Control role binding must have exactly one Group subject, got %v", groups)
	}
	return groups[0]
}

// TestAccessEntryMatchesControlRoleBinding pins the access entry to the
// RBAC surface it admits: the username and the single Kubernetes group of
// config/aws/access-entry.json.tpl must equal the Group subject that
// config/rbac/control_role_binding.yaml binds (#45).
func TestAccessEntryMatchesControlRoleBinding(t *testing.T) {
	group := controlGroup(t)

	doc, err := os.ReadFile(filepath.Join(repoRoot, "config", "aws", "access-entry.json.tpl"))
	if err != nil {
		t.Fatalf("Could not read access entry template: %v", err)
	}
	// The placeholders sit inside string values, so the template parses
	// as JSON unrendered.
	var entry accessEntry
	if err := json.Unmarshal(doc, &entry); err != nil {
		t.Fatalf("Access entry template is not valid JSON: %v", err)
	}

	if entry.Username != group {
		t.Errorf("Access entry username %q does not match RBAC Group subject %q", entry.Username, group)
	}
	if len(entry.KubernetesGroups) != 1 {
		t.Fatalf("Access entry must map exactly one Kubernetes group, got %v", entry.KubernetesGroups)
	}
	if entry.KubernetesGroups[0] != group {
		t.Errorf("Access entry group %q does not match RBAC Group subject %q", entry.KubernetesGroups[0], group)
	}
	if entry.Type != "STANDARD" {
		t.Errorf("Access entry type is %q, want STANDARD (the type that maps username and groups)", entry.Type)
	}
	if entry.PrincipalArn != "${DATAPLANE_ADMIN_ROLE_ARN}" {
		t.Errorf("Access entry principal is %q, want the data-plane administration role placeholder",
			entry.PrincipalArn)
	}
}

// forbiddenStrings name the shapes an IRSA or pod-identity grant takes in
// applied configuration.
var forbiddenStrings = []string{
	"eks.amazonaws.com/role-arn",
	"AWS_ROLE_ARN",
	"AWS_WEB_IDENTITY_TOKEN_FILE",
}

// stsAudienceRE matches a projected service-account token whose audience
// is the AWS STS endpoint, in YAML or JSON form.
var stsAudienceRE = regexp.MustCompile(`(?i)audience"?\s*[:=]\s*"?\s*sts\.amazonaws\.com`)

// TestConfigGrantsNoIAM enforces the zero-IAM contract (#45, note
// 25321100): no file under config/ may grant the operator or the member
// pods any AWS identity.
func TestConfigGrantsNoIAM(t *testing.T) {
	err := filepath.WalkDir(filepath.Join(repoRoot, "config"), func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		doc, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for _, forbidden := range forbiddenStrings {
			if strings.Contains(string(doc), forbidden) {
				t.Errorf("%s grants IAM via %q; the member operator and member pods must stay IAM-free",
					path, forbidden)
			}
		}
		if loc := stsAudienceRE.Find(doc); loc != nil {
			t.Errorf("%s projects a service-account token with an STS audience (%s); "+
				"the member operator and member pods must stay IAM-free", path, loc)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Could not walk config/: %v", err)
	}
}

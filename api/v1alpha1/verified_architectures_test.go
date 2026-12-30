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

package v1alpha1

import (
	"reflect"
	"strings"
	"testing"
)

// TestSupportedVerifiedArchitectures pins the allowlist the CRD marker on
// spec.verifiedArchitectures also states as string literals (#15): the
// marker cannot reference the constants, so the two can drift silently —
// this holds them together.
func TestSupportedVerifiedArchitectures(t *testing.T) {
	want := []string{"amd64", "arm64", "ppc64le", "s390x"}
	if !reflect.DeepEqual(SupportedVerifiedArchitectures, want) {
		t.Errorf("SupportedVerifiedArchitectures is %v, want %v: the CRD allowlist states the same values and must move with them",
			SupportedVerifiedArchitectures, want)
	}
}

// TestValidateVerifiedArchitectures covers every rule Validate enforces
// and the CRD schema states first: the allowlist, the set semantics and
// the legacy absence that validates clean.
func TestValidateVerifiedArchitectures(t *testing.T) {
	cases := []struct {
		name  string
		archs []string
		valid bool
	}{
		{"nil is the legacy state", nil, true},
		{"empty is the legacy state", []string{}, true},
		{"single supported architecture", []string{ArchAMD64}, true},
		{"a set of supported architectures", []string{ArchARM64, ArchAMD64}, true},
		{"every supported architecture", []string{ArchAMD64, ArchARM64, ArchPPC64LE, ArchS390X}, true},
		{"an unsupported architecture", []string{"riscv64"}, false},
		{"an unsupported value among supported ones", []string{ArchAMD64, "386"}, false},
		{"an empty value", []string{""}, false},
		{"an OS is not a GOARCH", []string{"linux"}, false},
		{"a duplicate value", []string{ArchAMD64, ArchAMD64}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			errs := ValidateVerifiedArchitectures(tc.archs)
			if tc.valid && len(errs) != 0 {
				t.Errorf("expected %v to validate clean, got %v", tc.archs, errs.ToAggregate())
			}
			if !tc.valid {
				if len(errs) == 0 {
					t.Fatalf("expected %v to be rejected", tc.archs)
				}
				if got := errs.ToAggregate().Error(); !strings.Contains(got, "spec.verifiedArchitectures") {
					t.Errorf("error %q does not name spec.verifiedArchitectures", got)
				}
			}
		})
	}
}

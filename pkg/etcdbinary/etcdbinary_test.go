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

package etcdbinary

import (
	"os"
	"path/filepath"
	"testing"
)

// The fixtures are the REAL `--version` outputs of the four origin-etcd
// digests the harness pins (harness/lib.sh), captured with
//
//	podman run --rm --entrypoint /usr/bin/etcd \
//	  quay.io/openshift/origin-etcd@<digest> --version
//
// digest → version, measured 2026-11-15:
//
//	sha256:3ecd805fb196c13db09f4c203101449bf632683ca037c8a293705eaedc150415 → 3.5.26 (V0, tag 4.20)
//	sha256:8e2ec5973ea5bec500b2652e69eeb3a6a94fe6fd2ef4ac9aadcacf562e887722 → 3.6.5  (V1, tag 4.22)
//	sha256:330bdb7c6abfc7d9a06bf1f198ccffa7cb54e809f5b4fe095c7e66c66502e915 → 3.6.16 (V2, tag 5.0)
//	sha256:b525b63b604620a2b6c851917f220c12d3dfe46f35fe8d98ed86e89d2abbf8e5 → 3.6.16 (V3, tag 5.1)
var fixtureVersions = map[string]string{
	"v0-3.5.26.txt":  "3.5.26",
	"v1-3.6.5.txt":   "3.6.5",
	"v2-3.6.16.txt":  "3.6.16",
	"v3-3.6.16.txt":  "3.6.16",
}

func TestParseVersionOutputRealFixtures(t *testing.T) {
	for name, want := range fixtureVersions {
		t.Run(name, func(t *testing.T) {
			out, err := os.ReadFile(filepath.Join("testdata", name))
			if err != nil {
				t.Fatalf("reading fixture: %v", err)
			}
			got, ok := ParseVersionOutput(string(out))
			if !ok {
				t.Fatalf("real --version output failed to parse:\n%s", out)
			}
			if got != want {
				t.Fatalf("parsed %q, want %q", got, want)
			}
		})
	}
}

func TestParseVersionOutputBadInput(t *testing.T) {
	for _, tc := range []struct {
		name string
		out  string
	}{
		{"empty output", ""},
		{"garbage", "not an etcd binary\n"},
		{"version line only, no match elsewhere", "etcdctl version: 3.5.26\n"},
		{"pre-release version", "etcd Version: 3.6.0-rc.1\nGit SHA: abc\n"},
		{"v prefix", "etcd Version: v3.6.16\nGit SHA: abc\n"},
		{"two version lines", "etcd Version: 3.6.16\netcd Version: 3.6.17\n"},
		{"CRLF line endings", "etcd Version: 3.6.16\r\nGit SHA: abc\r\n"},
		{"two-letter patch", "etcd Version: 3.6.1a\n"},
		{"bare version without the label", "3.6.16\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, ok := ParseVersionOutput(tc.out); ok {
				t.Fatalf("ParseVersionOutput(%q) = (%q, true), want ok=false", tc.out, got)
			}
		})
	}
}

func TestParseVersionOutputPlainVersionOnly(t *testing.T) {
	// The minimal output that must parse: one version line and nothing
	// else.
	got, ok := ParseVersionOutput("etcd Version: 3.5.26\n")
	if !ok || got != "3.5.26" {
		t.Fatalf("ParseVersionOutput = (%q, %v), want (3.5.26, true)", got, ok)
	}
}

func TestVersionCommand(t *testing.T) {
	want := []string{"/usr/bin/sh", "-ec", "/usr/bin/etcd --version > /dev/termination-log"}
	if len(VersionCommand) != len(want) {
		t.Fatalf("VersionCommand = %v, want %v", VersionCommand, want)
	}
	for i := range want {
		if VersionCommand[i] != want[i] {
			t.Fatalf("VersionCommand = %v, want %v", VersionCommand, want)
		}
	}
}

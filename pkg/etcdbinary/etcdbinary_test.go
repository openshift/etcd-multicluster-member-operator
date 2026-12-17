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

// The fixtures are the REAL `--version` outputs of four etcd operand builds,
// captured on 2026-11-15 from the since-retired OKD origin-etcd pins (the
// 4.20, 4.22, 5.0 and 5.1 tags; etcd 3.5.26, 3.6.5, 3.6.16 and 3.6.16).
// They are frozen sample text: the parser reads output shape, never an
// image reference. The current operand is the composed amd64+arm64 index of
// official OCP payload etcd digests (ADR-0053); its rungs and measured
// versions live in the superproject's scripts/lib.sh.
var fixtureVersions = map[string]string{
	"v0-3.5.26.txt": "3.5.26",
	"v1-3.6.5.txt":  "3.6.5",
	"v2-3.6.16.txt": "3.6.16",
	"v3-3.6.16.txt": "3.6.16",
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

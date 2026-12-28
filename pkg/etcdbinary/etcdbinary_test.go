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
	"v0-3.5.26.txt": etcd3526,
	"v1-3.6.5.txt":  "3.6.5",
	"v2-3.6.16.txt": etcd3616,
	"v3-3.6.16.txt": etcd3616,
}

// The etcd versions the captures measure most often, and the only OS the
// operand builds target.
const (
	etcd3526  = "3.5.26"
	etcd3616  = "3.6.16"
	linuxGOOS = "linux"
)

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
	if !ok || got != etcd3526 {
		t.Fatalf("ParseVersionOutput = (%q, %v), want (3.5.26, true)", got, ok)
	}
}

// releaseCaptures are the verbatim `etcd --version` outputs of the operand
// image of seven OpenShift releases on amd64 and arm64 (testdata/release,
// provenance in testdata/release/PROVENANCE.md): the release and its
// measured etcd version. The architecture is the file name's.
var releaseCaptures = map[string]string{
	"4.20.46": etcd3526,
	"4.20.49": etcd3526,
	"4.22.22": "3.6.13",
	"4.22.25": etcd3616,
	"4.22.27": etcd3616,
	"5.0.4":   etcd3616,
	"5.0.6":   etcd3616,
}

// TestParseReleaseCaptures reads every saved release capture (#15): each
// one must yield its etcd version AND the exact linux platform the build
// targets. The previous control parser returned no platform for all 14,
// because the binary prints `Go OS/Arch: `, not `OS/Arch: `.
func TestParseReleaseCaptures(t *testing.T) {
	seen := 0
	for release, wantVersion := range releaseCaptures {
		for _, arch := range []string{"amd64", "arm64"} {
			name := release + "." + arch + ".version"
			t.Run(name, func(t *testing.T) {
				out, err := os.ReadFile(filepath.Join("testdata", "release", name))
				if err != nil {
					t.Fatalf("reading capture: %v", err)
				}
				if v, ok := ParseVersionOutput(string(out)); !ok || v != wantVersion {
					t.Fatalf("ParseVersionOutput = (%q, %v), want (%q, true)", v, ok, wantVersion)
				}
				goos, goarch, ok := ParsePlatformOutput(string(out))
				if !ok || goos != linuxGOOS || goarch != arch {
					t.Fatalf("ParsePlatformOutput = (%q, %q, %v), want (linux, %s, true):\n%s", goos, goarch, ok, arch, out)
				}
			})
			seen++
		}
	}
	if seen != 14 {
		t.Fatalf("exercised %d captures, want all 14", seen)
	}
}

// TestParsePlatformOutputLegacyFixtures confirms the older amd64 fixtures
// carry the same platform line.
func TestParsePlatformOutputLegacyFixtures(t *testing.T) {
	for name := range fixtureVersions {
		t.Run(name, func(t *testing.T) {
			out, err := os.ReadFile(filepath.Join("testdata", name))
			if err != nil {
				t.Fatalf("reading fixture: %v", err)
			}
			goos, goarch, ok := ParsePlatformOutput(string(out))
			if !ok || goos != linuxGOOS || goarch != "amd64" {
				t.Fatalf("ParsePlatformOutput = (%q, %q, %v), want (linux, amd64, true)", goos, goarch, ok)
			}
		})
	}
}

// TestParsePlatformOutputBadInput pins the fail-closed shapes: an absent,
// malformed or conflicting platform report is no platform at all, never a
// guess. Policy (which platforms qualify) is the caller's; an unusual but
// well-formed report such as linux/ppc64le parses and is refused there.
func TestParsePlatformOutputBadInput(t *testing.T) {
	const head = "etcd Version: 3.6.16\nGit SHA: ac7f86271\nGo Version: go1.26.10\n"
	for _, tc := range []struct {
		name string
		out  string
	}{
		{"empty output", ""},
		{"no platform line", head},
		{"the bare OS/Arch prefix the old fixtures invented", head + "OS/Arch: linux/amd64\n"},
		{"lower-case prefix", head + "go os/arch: linux/amd64\n"},
		{"no slash", head + "Go OS/Arch: linux\n"},
		{"empty architecture", head + "Go OS/Arch: linux/\n"},
		{"empty OS", head + "Go OS/Arch: /amd64\n"},
		{"upper-case value", head + "Go OS/Arch: Linux/AMD64\n"},
		{"trailing text", head + "Go OS/Arch: linux/amd64 extra\n"},
		{"three parts", head + "Go OS/Arch: linux/amd64/v2\n"},
		{"CRLF line endings", "etcd Version: 3.6.16\r\nGo OS/Arch: linux/amd64\r\n"},
		{"conflicting reports", head + "Go OS/Arch: linux/amd64\nGo OS/Arch: linux/arm64\n"},
		{"duplicated report", head + "Go OS/Arch: linux/amd64\nGo OS/Arch: linux/amd64\n"},
		{"indented line", head + " Go OS/Arch: linux/amd64\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if goos, goarch, ok := ParsePlatformOutput(tc.out); ok {
				t.Fatalf("ParsePlatformOutput(%q) = (%q, %q, true), want ok=false", tc.out, goos, goarch)
			}
		})
	}
}

// TestParsePlatformOutputInterleavedStderr covers the flag probe's capture
// (`2>&1`): a warning line the binary writes to stderr may precede the
// version output, and the single platform line still decides.
func TestParsePlatformOutputInterleavedStderr(t *testing.T) {
	out := "{\"level\":\"warn\",\"msg\":\"flag is deprecated\"}\n" +
		"etcd Version: 3.6.16\nGit SHA: ac7f86271\nGo Version: go1.26.10\nGo OS/Arch: linux/arm64\n"
	goos, goarch, ok := ParsePlatformOutput(out)
	if !ok || goos != linuxGOOS || goarch != "arm64" {
		t.Fatalf("ParsePlatformOutput = (%q, %q, %v), want (linux, arm64, true)", goos, goarch, ok)
	}
	goos, goarch, ok = ParsePlatformOutput("Go OS/Arch: linux/ppc64le\n")
	if !ok || goos != linuxGOOS || goarch != "ppc64le" {
		t.Fatalf("a well-formed unusual platform parses (the caller refuses it): got (%q, %q, %v)", goos, goarch, ok)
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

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

package effectiveconfig

import (
	"reflect"
	"strconv"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

// msgUnsupported is the fragment a field.NotSupported rejection carries.
const msgUnsupported = "Unsupported value"

// baseline is the resolved production baseline (#15): what every unset
// field of an effective configuration resolves to, and therefore what an
// entirely empty config means.
var baseline = Resolved{
	BackendQuotaBytes:       DefaultBackendQuotaBytes,
	SnapshotCount:           DefaultSnapshotCount,
	HeartbeatIntervalMillis: DefaultHeartbeatIntervalMillis,
	ElectionTimeoutMillis:   DefaultElectionTimeoutMillis,
	CPURequestMillis:        DefaultCPURequestMillis,
	MemoryRequestBytes:      DefaultMemoryRequestBytes,
	PriorityClassName:       DefaultMemberPriorityClassName,
	LogLevel:                LogLevelNormal,
	MetricsLevel:            MetricsLevelExtensive,
	TLSMinVersion:           TLSMinVersion12,
}

// TestResolveBaseline pins the production baseline: a nil config (what a
// fresh quorum with no user opinion carries) and an entirely empty config
// (the explicit way to opt a member into it) resolve identically, and the
// resolved values are the HyperShift production posture the CRD defaults
// also state.
func TestResolveBaseline(t *testing.T) {
	if got := Resolve(nil); !reflect.DeepEqual(got, baseline) {
		t.Errorf("nil config resolved to %+v, want the baseline %+v", got, baseline)
	}
	if got := Resolve(&memberv1alpha1.MemberEffectiveConfig{}); !reflect.DeepEqual(got, baseline) {
		t.Errorf("empty config resolved to %+v, want the baseline %+v", got, baseline)
	}
}

// TestResolvePassthrough checks that every set field survives resolution
// untouched and that no default bleeds into a set field.
func TestResolvePassthrough(t *testing.T) {
	cfg := &memberv1alpha1.MemberEffectiveConfig{
		BackendQuotaBytes:       2147483648,
		SnapshotCount:           5000,
		HeartbeatIntervalMillis: 200,
		ElectionTimeoutMillis:   4000,
		CPURequestMillis:        500,
		MemoryRequestBytes:      1073741824,
		CPULimitMillis:          1000,
		MemoryLimitBytes:        2147483648,
		PriorityClassName:       "site-etcd",
		LogLevel:                LogLevelDebug,
		MetricsLevel:            MetricsLevelBasic,
		TLSMinVersion:           TLSMinVersion13,
		TLSCipherSuites:         nil,
	}
	got := Resolve(cfg)
	want := baseline
	want.BackendQuotaBytes = 2147483648
	want.SnapshotCount = 5000
	want.HeartbeatIntervalMillis = 200
	want.ElectionTimeoutMillis = 4000
	want.CPURequestMillis = 500
	want.MemoryRequestBytes = 1073741824
	want.CPULimitMillis = 1000
	want.MemoryLimitBytes = 2147483648
	want.PriorityClassName = "site-etcd"
	want.LogLevel = LogLevelDebug
	want.MetricsLevel = MetricsLevelBasic
	want.TLSMinVersion = TLSMinVersion13
	if !reflect.DeepEqual(got, want) {
		t.Errorf("resolved to %+v, want %+v", got, want)
	}
	// A limit is a limit: zero stays zero (no limit), never a default.
	if Resolve(&memberv1alpha1.MemberEffectiveConfig{}).CPULimitMillis != 0 {
		t.Error("an unset CPU limit resolved to a limit; omitted limits mean no limit")
	}
}

// TestEtcdArgs pins the canonical flag render: the exact flags, values and
// order the member operator places on the etcd container, so the control
// operator (which vendors this package) predicts the same args.
func TestEtcdArgs(t *testing.T) {
	if got := baseline.EtcdArgs(); !equalStrings(got, []string{
		"--quota-backend-bytes=" + strconv.FormatInt(DefaultBackendQuotaBytes, 10),
		"--snapshot-count=" + strconv.FormatInt(int64(DefaultSnapshotCount), 10),
		"--heartbeat-interval=" + strconv.FormatInt(int64(DefaultHeartbeatIntervalMillis), 10),
		"--election-timeout=" + strconv.FormatInt(int64(DefaultElectionTimeoutMillis), 10),
		"--log-level=info",
		"--metrics=extensive",
		"--tls-min-version=TLS1.2",
	}) {
		t.Errorf("baseline args rendered as %v", got)
	}

	tuned := baseline
	tuned.TLSCipherSuites = SupportedTLSCipherSuites[:2]
	got := strings.Join(tuned.EtcdArgs(), " ")
	if !strings.Contains(got, "--cipher-suites="+strings.Join(SupportedTLSCipherSuites[:2], ",")) {
		t.Errorf("tuned args %q do not name the requested suites in order", got)
	}

	// TLS 1.3 carries no suite list: the binaries reject one, so the
	// render never emits the flag.
	tls13 := baseline
	tls13.TLSMinVersion = TLSMinVersion13
	tls13.TLSCipherSuites = nil
	if args := strings.Join(tls13.EtcdArgs(), " "); strings.Contains(args, "--cipher-suites") {
		t.Errorf("TLS 1.3 args %q must not name cipher suites", args)
	}
}

// TestResources checks the request and limit render: the baseline requests
// with no limits, and only the limits the configuration actually sets.
func TestResources(t *testing.T) {
	base := baseline.Resources()
	if cpu := base.Requests.Cpu().String(); cpu != "300m" {
		t.Errorf("baseline CPU request rendered as %s, want 300m", cpu)
	}
	if mem := base.Requests.Memory().String(); mem != "600Mi" {
		t.Errorf("baseline memory request rendered as %s, want 600Mi", mem)
	}
	if base.Limits != nil {
		t.Errorf("baseline rendered limits %v; omitted limits mean no limit", base.Limits)
	}

	limited := baseline
	limited.CPULimitMillis = 2
	got := limited.Resources()
	if got.Limits == nil || got.Limits.Cpu().String() != "2m" {
		t.Errorf("CPU limit rendered as %v, want 2m", got.Limits)
	}
	if _, ok := got.Limits[corev1.ResourceMemory]; ok {
		t.Errorf("memory limit rendered as %v; only the CPU limit was set", got.Limits)
	}
}

// equalStrings compares two slices in order.
func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// TestValidate is the fail-closed gate the webhook and the member
// controller share (#15): everything the CRD schema rejects in CEL is
// rejected here too, including both timing fields at both boundaries.
func TestValidate(t *testing.T) {
	pair := func(heartbeat, election int32) *memberv1alpha1.MemberEffectiveConfig {
		return &memberv1alpha1.MemberEffectiveConfig{HeartbeatIntervalMillis: heartbeat, ElectionTimeoutMillis: election}
	}
	cases := []struct {
		name     string
		cfg      *memberv1alpha1.MemberEffectiveConfig
		fragment string // empty means valid
	}{
		{"nil config is nothing to validate", nil, ""},
		{"empty config is the baseline", &memberv1alpha1.MemberEffectiveConfig{}, ""},
		{"baseline timing pair", pair(100, 1000), ""},
		{"timing boundaries", pair(100, 50000), ""},
		{"timing upper boundary", pair(5000, 50000), ""},
		{"heartbeat without election", pair(500, 0), "creation-time pair"},
		{"election without heartbeat", pair(0, 5000), "creation-time pair"},
		{"election below ten heartbeats", pair(500, 4999), "at least ten times"},
		{"election at exactly ten heartbeats", pair(500, 5000), ""},
		{"heartbeat below the floor", pair(99, 1000), "between 100 and 5000"},
		{"heartbeat above the ceiling", pair(5001, 50000), "between 100 and 5000"},
		{"election below the floor", pair(100, 999), "between 1000 and 50000"},
		{"election above the ceiling", pair(100, 50001), "between 1000 and 50000"},
		{"quota below the floor",
			&memberv1alpha1.MemberEffectiveConfig{BackendQuotaBytes: 536870912}, "between 1073741824 and 8589934592"},
		{"quota above the cap",
			&memberv1alpha1.MemberEffectiveConfig{BackendQuotaBytes: 12884901888}, "between 1073741824 and 8589934592"},
		{"quota at the cap",
			&memberv1alpha1.MemberEffectiveConfig{BackendQuotaBytes: MaxBackendQuotaBytes}, ""},
		{"snapshot below the floor",
			&memberv1alpha1.MemberEffectiveConfig{SnapshotCount: 999}, "between 1000 and 100000"},
		{"snapshot above the ceiling",
			&memberv1alpha1.MemberEffectiveConfig{SnapshotCount: 100001}, "between 1000 and 100000"},
		{"requests below the floor",
			&memberv1alpha1.MemberEffectiveConfig{CPURequestMillis: 9}, "between 10 and 32000"},
		{"requests above the ceiling",
			&memberv1alpha1.MemberEffectiveConfig{MemoryRequestBytes: 137438953473}, "between 33554432 and 68719476736"},
		{"cpu limit below the request",
			&memberv1alpha1.MemberEffectiveConfig{CPURequestMillis: 300, CPULimitMillis: 299},
			"greater than or equal to cpuRequestMillis"},
		{"cpu limit at the request",
			&memberv1alpha1.MemberEffectiveConfig{CPURequestMillis: 300, CPULimitMillis: 300}, ""},
		{"memory limit below the request",
			&memberv1alpha1.MemberEffectiveConfig{MemoryRequestBytes: 629145600, MemoryLimitBytes: 629145599},
			"greater than or equal to memoryRequestBytes"},
		{"priority name too long",
			&memberv1alpha1.MemberEffectiveConfig{PriorityClassName: strings.Repeat("a", 254)}, "at most 253 characters"},
		{"unknown log level", &memberv1alpha1.MemberEffectiveConfig{LogLevel: "Verbose"}, msgUnsupported},
		{"debug log level", &memberv1alpha1.MemberEffectiveConfig{LogLevel: LogLevelDebug}, ""},
		{"unknown metrics level", &memberv1alpha1.MemberEffectiveConfig{MetricsLevel: "Full"}, msgUnsupported},
		{"unknown TLS minimum", &memberv1alpha1.MemberEffectiveConfig{TLSMinVersion: "VersionTLS11"}, msgUnsupported},
		{"supported cipher", &memberv1alpha1.MemberEffectiveConfig{
			TLSCipherSuites: SupportedTLSCipherSuites[1:2]}, ""},
		{"unsupported cipher", &memberv1alpha1.MemberEffectiveConfig{
			TLSCipherSuites: []string{"TLS_RSA_WITH_3DES_EDE_CBC_SHA"}}, msgUnsupported},
		{"cipher list under a TLS 1.3 minimum", &memberv1alpha1.MemberEffectiveConfig{
			TLSMinVersion:   TLSMinVersion13,
			TLSCipherSuites: SupportedTLSCipherSuites[:1]}, "no configurable cipher list"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			errs := Validate(tc.cfg)
			if tc.fragment == "" {
				if len(errs) != 0 {
					t.Fatalf("expected the config to be valid, got %v", errs.ToAggregate())
				}
				return
			}
			if len(errs) == 0 {
				t.Fatalf("expected a rejection naming %q, got admitted", tc.fragment)
			}
			agg := errs.ToAggregate().Error()
			if !strings.Contains(agg, tc.fragment) {
				t.Errorf("rejection %q does not say %q", agg, tc.fragment)
			}
			if !strings.Contains(agg, "spec.effectiveConfig") {
				t.Errorf("rejection %q does not name spec.effectiveConfig", agg)
			}
		})
	}
}

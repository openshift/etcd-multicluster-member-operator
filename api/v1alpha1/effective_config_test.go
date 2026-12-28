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
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

// TestMemberSpecOmitsAbsentEffectiveConfig pins the wire contract that
// keeps a legacy Member byte-for-byte stable (#15): a MemberSpec without
// an effective configuration serializes without the field at all, so
// nothing is defaulted into a Member that never opted in — no hidden
// baseline appears in a re-published spec, and the rendered pod, hash and
// resources cannot drift across a member-operator upgrade.
func TestMemberSpecOmitsAbsentEffectiveConfig(t *testing.T) {
	b, err := json.Marshal(MemberSpec{QuorumName: "cluster1", MemberName: "cluster1-dp1"})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), "effectiveConfig") {
		t.Errorf("a spec without a config serialized %s; the field must stay absent", b)
	}
}

// TestMemberEffectiveConfigEmptySerializesEmpty pins that an entirely
// empty config is the way to opt a member into the production baseline
// (#15): every field is omitempty, so {} stays {} on the wire and the
// baseline comes solely from the CRD's frozen defaults and the resolver
// in pkg/effectiveconfig — never from a value smuggled into the object.
func TestMemberEffectiveConfigEmptySerializesEmpty(t *testing.T) {
	b, err := json.Marshal(MemberEffectiveConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != "{}" {
		t.Errorf("an empty config serialized as %s, want {}", b)
	}
}

// TestMemberEffectiveConfigRoundTrip checks that a fully explicit config
// survives a marshal/unmarshal cycle unchanged: the projected decision
// control writes is the decision the plane reads.
func TestMemberEffectiveConfigRoundTrip(t *testing.T) {
	cfg := MemberEffectiveConfig{
		BackendQuotaBytes:       4294967296,
		SnapshotCount:           5000,
		HeartbeatIntervalMillis: 250,
		ElectionTimeoutMillis:   5000,
		CPURequestMillis:        500,
		MemoryRequestBytes:      1073741824,
		CPULimitMillis:          1000,
		MemoryLimitBytes:        2147483648,
		PriorityClassName:       "site-etcd",
		LogLevel:                "Debug",
		MetricsLevel:            "Basic",
		TLSMinVersion:           "VersionTLS12",
		TLSCipherSuites:         []string{"TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"},
	}
	b, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var back MemberEffectiveConfig
	if err := json.Unmarshal(b, &back); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(cfg, back) {
		t.Errorf("round trip changed the config: %+v became %+v", cfg, back)
	}
}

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
	"encoding/json"
	"testing"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
)

// TestRenderedComparisonSurvivesQuantityRoundTrip documents why the
// applied-configuration gate (#15) compares the rendered pod by canonical
// JSON instead of DeepEqual: a resource.Quantity that went through the
// API server — created as "300m", stored, read back — does not DeepEqual
// the freshly constructed quantity of the same value, because the two
// keep different internal representations. DeepEqual would withhold the
// identity from every real pod forever; the canonical JSON encoding of
// both is "300m", so the comparison holds exactly when the values do.
func TestRenderedComparisonSurvivesQuantityRoundTrip(t *testing.T) {
	desiredCPU := resource.NewMilliQuantity(300, resource.DecimalSI)
	liveCPU := resource.MustParse("300m") // what an API-server round-trip leaves behind
	if equality.Semantic.DeepEqual(desiredCPU, liveCPU) {
		t.Fatal("precondition: DeepEqual must fail on the round-tripped quantity, or this test's premise is stale")
	}
	d, err := json.Marshal(desiredCPU)
	if err != nil {
		t.Fatal(err)
	}
	l, err := json.Marshal(liveCPU)
	if err != nil {
		t.Fatal(err)
	}
	if string(d) != string(l) {
		t.Errorf("canonical JSON of the same CPU request differs: %s vs %s", d, l)
	}

	desiredMem := resource.NewQuantity(629145600, resource.BinarySI)
	liveMem := resource.MustParse("600Mi")
	dm, err := json.Marshal(desiredMem)
	if err != nil {
		t.Fatal(err)
	}
	lm, err := json.Marshal(liveMem)
	if err != nil {
		t.Fatal(err)
	}
	if string(dm) != string(lm) {
		t.Errorf("canonical JSON of the same memory request differs: %s vs %s", dm, lm)
	}
	// And a genuinely different value must still compare different.
	other, err := json.Marshal(resource.MustParse("301m"))
	if err != nil {
		t.Fatal(err)
	}
	if string(other) == string(l) {
		t.Error("a different CPU request compared equal in canonical JSON")
	}
}

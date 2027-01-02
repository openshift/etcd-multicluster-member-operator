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

package main

import "testing"

func TestWebhookModeSelection(t *testing.T) {
	cases := []struct {
		name           string
		port           int
		certPath       string
		wantManageCert bool
		wantRegister   bool
	}{
		{
			name:           "plain kustomize self-managed webhook PKI",
			port:           9443,
			certPath:       "",
			wantManageCert: true,
			wantRegister:   true,
		},
		{
			name:           "OLM webhookdefinitions mounted cert skips self-managed PKI",
			port:           9443,
			certPath:       "/apiserver.local.config/certificates",
			wantManageCert: false,
			wantRegister:   true,
		},
		{
			name:           "disabled webhook port without cert path",
			port:           -1,
			certPath:       "",
			wantManageCert: false,
			wantRegister:   false,
		},
		{
			name:           "disabled webhook port with cert path",
			port:           -1,
			certPath:       "/apiserver.local.config/certificates",
			wantManageCert: false,
			wantRegister:   false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := shouldManageWebhookCerts(tc.port, tc.certPath); got != tc.wantManageCert {
				t.Fatalf("shouldManageWebhookCerts(%d, %q) = %v, want %v",
					tc.port, tc.certPath, got, tc.wantManageCert)
			}
			if got := shouldRegisterWebhook(tc.port); got != tc.wantRegister {
				t.Fatalf("shouldRegisterWebhook(%d) = %v, want %v",
					tc.port, got, tc.wantRegister)
			}
		})
	}
}

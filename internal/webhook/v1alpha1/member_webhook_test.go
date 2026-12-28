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
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

const (
	// fixtureQuorum is the quorum the live projected Member belongs to.
	fixtureQuorum = "cluster1"
	// fixtureName is the live Member's name: <quorum>-<dataplane>.
	fixtureName = "cluster1-dp1"
	// fixtureAddress and fixtureNode are the live advertisement: the node
	// IP the member serves on and the node that IP belongs to.
	fixtureAddress = "10.89.1.219"
	fixtureNode    = "dp1-control-plane"
	// fixtureReadvertiseAddress and fixtureReadvertiseNode are the
	// replacement advertisement the re-advertise cases write.
	fixtureReadvertiseAddress = "10.89.1.220"
	fixtureReadvertiseNode    = "dp1-worker"
	// fixtureImage is the digest-pinned operand image the live Member
	// carries (the V1 rung of the superproject's committed cache).
	fixtureImage = "kind-registry:5000/etcd-payload@sha256:4a158b795e9630a1dc3fd80bb84ba93c2b05400f16a19b0a3f86f3b01bb039fc"
	// fixtureDataDir is the hostPath default the live Member carries.
	fixtureDataDir = "/var/lib/kubelet/etcd-multicluster/cluster1/cluster1-dp1"
	// fixtureCASecret and fixtureCertSecret name the member's PKI.
	fixtureCASecret   = "cluster1-ca"
	fixtureCertSecret = "cluster1-dp1-tls"

	// fixtureOwnerClusterID is the management cluster's kube-system
	// Namespace UID and fixtureOwnerUID the owning EtcdCluster's UID in
	// the projected owner provenance (#53).
	fixtureOwnerClusterID = "b0f4b7c2-9f0e-4c1d-8a3b-2e5d6f7a8b9c"
	fixtureOwnerUID       = "d1e5f8a3-0b2c-4d6e-9f1a-3c7b8d9e0f1a"
	// fixtureOtherUID is a second cluster/owner UID the mutation cases
	// write; any value but the fixture's own proves the freeze.
	fixtureOtherUID = "00000000-0000-0000-0000-000000000000"
	// fixtureOtherQuorum names a second quorum the owner/name cases write.
	fixtureOtherQuorum = "cluster9"
	// fixtureOtherNamespace is another management namespace, for the owner-label
	// mismatch case.
	fixtureOtherNamespace = "hub-b"

	// fixtureRestoreSecret names the restore Secret a restoring fixture
	// carries (#6): the fixed namespace-local name, always inside the
	// 63-character budget.
	fixtureRestoreSecret = "restore-snapshot"

	// pathRestore is the restore path in rejection messages.
	pathRestore = "spec.restore"

	// stateExisting is the joining member's initialClusterState.
	stateExisting = "existing"

	// pathOwner is the owner provenance path in rejection messages.
	pathOwner = "spec.owner"

	// pathEffectiveConfig is the effective workload configuration path in
	// rejection messages (#15).
	pathEffectiveConfig = "spec.effectiveConfig"

	// pathVerifiedArchitectures is the platform scheduling restriction
	// path in rejection messages (#15).
	pathVerifiedArchitectures = "spec.verifiedArchitectures"

	// Assertion fragments that recur across the tables.
	pathQuorumName = "spec.quorumName"
	pathMemberName = "spec.memberName"
	msgRequired    = "required"
	msgImmutable   = "is immutable after creation"
)

// liveMember transcribes the projected Member dumped from the running kind
// fleet (work item #41, plan ground truth): an adopted, bootstrapped
// hostPath member of quorum cluster1 on plane dp1.
func liveMember() *memberv1alpha1.Member {
	return &memberv1alpha1.Member{
		ObjectMeta: metav1.ObjectMeta{Name: fixtureName, Namespace: fixtureQuorum, Generation: 2},
		Spec: memberv1alpha1.MemberSpec{
			QuorumName:          fixtureQuorum,
			MemberName:          fixtureName,
			Image:               fixtureImage,
			Advertisement:       memberv1alpha1.MemberAdvertisement{Address: fixtureAddress, NodeName: fixtureNode},
			ClientPort:          2379,
			PeerPort:            2380,
			DataDir:             fixtureDataDir,
			InitialClusterState: "new",
			InitialClusterToken: fixtureQuorum,
			InitialCluster: []memberv1alpha1.MemberPeer{
				{Name: fixtureName, PeerURL: "https://" + fixtureAddress + ":32611"},
			},
			TLS: memberv1alpha1.MemberTLS{CASecretName: fixtureCASecret, CertSecretName: fixtureCertSecret},
		},
		Status: memberv1alpha1.MemberStatus{
			ClientNodePort: 31677,
			PeerNodePort:   32611,
			NodeIP:         fixtureAddress,
		},
	}
}

// pvcBackedMember is the live member with its storage moved to a data
// claim, the shape a Dataplane with volumeClaimTemplates projects.
func pvcBackedMember() *memberv1alpha1.Member {
	m := liveMember()
	m.Spec.DataDir = ""
	m.Spec.VolumeClaimTemplates = []memberv1alpha1.MemberVolumeClaimTemplate{dataClaimTemplate()}
	return m
}

// dataClaimTemplate is the data claim template the PVC fixture carries.
func dataClaimTemplate() memberv1alpha1.MemberVolumeClaimTemplate {
	return memberv1alpha1.MemberVolumeClaimTemplate{
		Name: "data",
		Spec: &corev1.PersistentVolumeClaimSpec{
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			StorageClassName: new("etcd-gp3"),
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("8Gi")},
			},
		},
	}
}

// completeOwner is the provenance the control operator stamps on the live
// Member: the management cluster's kube-system Namespace UID plus the
// owning EtcdCluster's namespace, name (the quorum) and UID (#53).
func completeOwner() memberv1alpha1.MemberOwner {
	return memberv1alpha1.MemberOwner{
		ClusterID: fixtureOwnerClusterID,
		Namespace: fixtureQuorum,
		Name:      fixtureQuorum,
		UID:       fixtureOwnerUID,
	}
}

// effectiveConfig is the tuned effective workload configuration the #15
// mutation cases project: a valid, fully explicit config, the shape the
// control operator resolves for a quorum whose user set every knob.
func effectiveConfig() *memberv1alpha1.MemberEffectiveConfig {
	return &memberv1alpha1.MemberEffectiveConfig{
		BackendQuotaBytes:       8589934592,
		SnapshotCount:           20000,
		HeartbeatIntervalMillis: 200,
		ElectionTimeoutMillis:   4000,
		CPURequestMillis:        300,
		MemoryRequestBytes:      629145600,
		PriorityClassName:       "etcd-multicluster-member",
		LogLevel:                "Normal",
		MetricsLevel:            "Extensive",
		TLSMinVersion:           "VersionTLS12",
		TLSCipherSuites:         []string{"TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"},
	}
}

// rejected asserts the error names the field path and carries the message
// fragment, so the assertions hold on meaning, not exact wording.
func rejected(t *testing.T, err error, path, fragment string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected rejection naming %s, got admitted", path)
	}
	if !strings.Contains(err.Error(), path) {
		t.Errorf("error does not name %s: %v", path, err)
	}
	if !strings.Contains(err.Error(), fragment) {
		t.Errorf("error does not say %q: %v", fragment, err)
	}
}

// TestValidateNamespaceOwnership is the projection rule that replaced
// "namespace == quorumName" (#54, ADR-0049): the namespace is named by the
// quorum's fleet identity, so the quorum's name lives in its ownership labels
// and the webhook checks the Member against those.
func TestValidateNamespaceOwnership(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := memberv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	nsWith := func(labels map[string]string) *corev1.Namespace {
		return &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "cluster1-1a2b3c4d", Labels: labels}}
	}
	validatorFor := func(objs ...client.Object) MemberCustomValidator {
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
		return MemberCustomValidator{Reader: c}
	}
	member := func() *memberv1alpha1.Member {
		m := liveMember()
		m.Namespace = "cluster1-1a2b3c4d"
		m.Spec.Owner = completeOwner()
		return m
	}

	t.Run("admits a Member in a namespace labelled for its quorum", func(t *testing.T) {
		v := validatorFor(nsWith(map[string]string{
			memberv1alpha1.LabelQuorumName:      fixtureQuorum,
			memberv1alpha1.LabelQuorumNamespace: fixtureQuorum,
		}))
		if _, err := v.ValidateCreate(context.Background(), member()); err != nil {
			t.Errorf("expected the labelled namespace to admit the Member, got %v", err)
		}
	})

	t.Run("rejects a namespace labelled for another quorum", func(t *testing.T) {
		v := validatorFor(nsWith(map[string]string{
			memberv1alpha1.LabelQuorumName:      fixtureOtherQuorum,
			memberv1alpha1.LabelQuorumNamespace: fixtureQuorum,
		}))
		_, err := v.ValidateCreate(context.Background(), member())
		if err == nil || !strings.Contains(err.Error(), "labelled quorum-name") {
			t.Errorf("expected a quorum-name label rejection, got %v", err)
		}
	})

	t.Run("rejects an unlabelled namespace", func(t *testing.T) {
		v := validatorFor(nsWith(nil))
		_, err := v.ValidateCreate(context.Background(), member())
		if err == nil || !strings.Contains(err.Error(), "quorum-name") {
			t.Errorf("expected an unlabelled namespace to be refused, got %v", err)
		}
	})

	t.Run("rejects a namespace whose owner label disagrees with spec.owner", func(t *testing.T) {
		v := validatorFor(nsWith(map[string]string{
			memberv1alpha1.LabelQuorumName:      fixtureQuorum,
			memberv1alpha1.LabelQuorumNamespace: fixtureOtherNamespace,
		}))
		_, err := v.ValidateCreate(context.Background(), member())
		if err == nil || !strings.Contains(err.Error(), "not the owner's") {
			t.Errorf("expected an owner mismatch rejection, got %v", err)
		}
	})

	t.Run("rejects a Member whose namespace does not exist", func(t *testing.T) {
		v := validatorFor()
		_, err := v.ValidateCreate(context.Background(), member())
		if err == nil || !strings.Contains(err.Error(), "reading namespace") {
			t.Errorf("expected a missing-namespace rejection, got %v", err)
		}
	})
}

func TestValidateCreate(t *testing.T) {
	validator := MemberCustomValidator{}
	ctx := context.Background()

	t.Run("accepts the live projected Member", func(t *testing.T) {
		if _, err := validator.ValidateCreate(ctx, liveMember()); err != nil {
			t.Errorf("expected the live Member to be admitted, got %v", err)
		}
	})

	t.Run("accepts the live projected Member with a complete owner", func(t *testing.T) {
		m := liveMember()
		m.Spec.Owner = completeOwner()
		if _, err := validator.ValidateCreate(ctx, m); err != nil {
			t.Errorf("expected the live Member with an owner to be admitted, got %v", err)
		}
	})

	t.Run("accepts a founding Member created with a restore", func(t *testing.T) {
		m := liveMember()
		m.Spec.Restore = memberv1alpha1.MemberRestore{SecretName: fixtureRestoreSecret}
		if _, err := validator.ValidateCreate(ctx, m); err != nil {
			t.Errorf("expected a founding Member with a restore to be admitted, got %v", err)
		}
	})

	t.Run("rejects a restore on a joining Member", func(t *testing.T) {
		m := liveMember()
		m.Spec.Restore = memberv1alpha1.MemberRestore{SecretName: fixtureRestoreSecret}
		m.Spec.InitialClusterState = stateExisting
		_, err := validator.ValidateCreate(ctx, m)
		rejected(t, err, pathRestore, "founding member")
	})

	t.Run("effective workload configuration (#15)", func(t *testing.T) {
		t.Run("accepts an empty config, the production baseline", func(t *testing.T) {
			m := liveMember()
			m.Spec.EffectiveConfig = &memberv1alpha1.MemberEffectiveConfig{}
			if _, err := validator.ValidateCreate(ctx, m); err != nil {
				t.Errorf("expected an empty effectiveConfig to be admitted, got %v", err)
			}
		})
		t.Run("accepts a fully explicit valid config", func(t *testing.T) {
			m := liveMember()
			m.Spec.EffectiveConfig = effectiveConfig()
			if _, err := validator.ValidateCreate(ctx, m); err != nil {
				t.Errorf("expected a valid effectiveConfig to be admitted, got %v", err)
			}
		})
		t.Run("rejects a heartbeat without its election timeout", func(t *testing.T) {
			m := liveMember()
			m.Spec.EffectiveConfig = effectiveConfig()
			m.Spec.EffectiveConfig.ElectionTimeoutMillis = 0
			_, err := validator.ValidateCreate(ctx, m)
			rejected(t, err, pathEffectiveConfig, "creation-time pair")
		})
		t.Run("rejects an election timeout under ten heartbeats", func(t *testing.T) {
			m := liveMember()
			m.Spec.EffectiveConfig = effectiveConfig()
			m.Spec.EffectiveConfig.ElectionTimeoutMillis = 1999
			_, err := validator.ValidateCreate(ctx, m)
			rejected(t, err, pathEffectiveConfig, "at least ten times")
		})
		t.Run("rejects a cipher list under a TLS 1.3 minimum", func(t *testing.T) {
			m := liveMember()
			m.Spec.EffectiveConfig = effectiveConfig()
			m.Spec.EffectiveConfig.TLSMinVersion = "VersionTLS13"
			_, err := validator.ValidateCreate(ctx, m)
			rejected(t, err, pathEffectiveConfig, "no configurable cipher list")
		})
		t.Run("rejects an unsupported cipher suite", func(t *testing.T) {
			m := liveMember()
			m.Spec.EffectiveConfig = effectiveConfig()
			m.Spec.EffectiveConfig.TLSCipherSuites = []string{"TLS_RSA_WITH_AES_128_CBC_SHA"}
			_, err := validator.ValidateCreate(ctx, m)
			rejected(t, err, pathEffectiveConfig, "Unsupported value")
		})
		t.Run("rejects a limit below its request", func(t *testing.T) {
			m := liveMember()
			m.Spec.EffectiveConfig = effectiveConfig()
			m.Spec.EffectiveConfig.CPULimitMillis = 299
			_, err := validator.ValidateCreate(ctx, m)
			rejected(t, err, pathEffectiveConfig, "greater than or equal to cpuRequestMillis")
		})
	})

	t.Run("verified architectures (#15)", func(t *testing.T) {
		t.Run("accepts a single verified architecture", func(t *testing.T) {
			m := liveMember()
			m.Spec.VerifiedArchitectures = []string{memberv1alpha1.ArchAMD64}
			if _, err := validator.ValidateCreate(ctx, m); err != nil {
				t.Errorf("expected a single verified architecture to be admitted, got %v", err)
			}
		})
		t.Run("accepts a set of verified architectures", func(t *testing.T) {
			m := liveMember()
			m.Spec.VerifiedArchitectures = []string{memberv1alpha1.ArchAMD64, memberv1alpha1.ArchARM64}
			if _, err := validator.ValidateCreate(ctx, m); err != nil {
				t.Errorf("expected a set of verified architectures to be admitted, got %v", err)
			}
		})
		t.Run("rejects an unsupported architecture", func(t *testing.T) {
			m := liveMember()
			m.Spec.VerifiedArchitectures = []string{"riscv64"}
			_, err := validator.ValidateCreate(ctx, m)
			rejected(t, err, pathVerifiedArchitectures, "Unsupported value")
		})
		t.Run("rejects a duplicate architecture", func(t *testing.T) {
			m := liveMember()
			m.Spec.VerifiedArchitectures = []string{memberv1alpha1.ArchAMD64, memberv1alpha1.ArchAMD64}
			_, err := validator.ValidateCreate(ctx, m)
			rejected(t, err, pathVerifiedArchitectures, "Duplicate value")
		})
	})

	cases := []struct {
		name     string
		mutate   func(*memberv1alpha1.Member)
		path     string
		fragment string
	}{
		{"name is not the memberName", func(m *memberv1alpha1.Member) { m.Spec.MemberName = "cluster1-dp9" },
			pathMemberName, "must equal metadata.name"},
		{"caSecretName empty", func(m *memberv1alpha1.Member) { m.Spec.TLS.CASecretName = "" },
			"spec.tls.caSecretName", msgRequired},
		{"certSecretName empty", func(m *memberv1alpha1.Member) { m.Spec.TLS.CertSecretName = "" },
			"spec.tls.certSecretName", msgRequired},
		{"clientPort zero", func(m *memberv1alpha1.Member) { m.Spec.ClientPort = 0 },
			"spec.clientPort", "must not be zero"},
		{"peerPort zero", func(m *memberv1alpha1.Member) { m.Spec.PeerPort = 0 },
			"spec.peerPort", "must not be zero"},
		{"quorumName empty", func(m *memberv1alpha1.Member) { m.Spec.QuorumName = "" },
			pathQuorumName, msgRequired},
		{"memberName empty", func(m *memberv1alpha1.Member) { m.Spec.MemberName = "" },
			pathMemberName, msgRequired},
		{"owner.clusterID empty", func(m *memberv1alpha1.Member) { m.Spec.Owner = completeOwner(); m.Spec.Owner.ClusterID = "" },
			"spec.owner.clusterID", msgRequired},
		{"owner.namespace empty", func(m *memberv1alpha1.Member) { m.Spec.Owner = completeOwner(); m.Spec.Owner.Namespace = "" },
			"spec.owner.namespace", msgRequired},
		{"owner.uid empty", func(m *memberv1alpha1.Member) { m.Spec.Owner = completeOwner(); m.Spec.Owner.UID = "" },
			"spec.owner.uid", msgRequired},
		{"owner.name empty", func(m *memberv1alpha1.Member) { m.Spec.Owner = completeOwner(); m.Spec.Owner.Name = "" },
			"spec.owner.name", "must equal spec.quorumName"},
		{"owner.name not the quorumName", func(m *memberv1alpha1.Member) { m.Spec.Owner = completeOwner(); m.Spec.Owner.Name = fixtureOtherQuorum },
			"spec.owner.name", "must equal spec.quorumName"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := liveMember()
			tc.mutate(m)
			_, err := validator.ValidateCreate(ctx, m)
			rejected(t, err, tc.path, tc.fragment)
		})
	}
}

func TestValidateUpdate(t *testing.T) {
	validator := MemberCustomValidator{}
	ctx := context.Background()

	t.Run("accepts a re-publish of the unchanged spec", func(t *testing.T) {
		// This is what control does every reconcile; a false reject here
		// breaks the whole system.
		_, err := validator.ValidateUpdate(ctx, liveMember(), liveMember())
		if err != nil {
			t.Errorf("expected an unchanged re-publish to be admitted, got %v", err)
		}
	})

	t.Run("accepts a rewritten initialCluster (bootstrap completion)", func(t *testing.T) {
		oldM, newM := liveMember(), liveMember()
		newM.Spec.InitialCluster = []memberv1alpha1.MemberPeer{
			{Name: fixtureName, PeerURL: "https://" + fixtureAddress + ":32611"},
			{Name: "cluster1-dp2", PeerURL: "https://10.89.1.220:32611"},
		}
		newM.Spec.InitialClusterState = stateExisting
		if _, err := validator.ValidateUpdate(ctx, oldM, newM); err != nil {
			t.Errorf("expected bootstrap completion to be admitted, got %v", err)
		}
	})

	t.Run("advertisement", func(t *testing.T) {
		t.Run("accepts a re-advertise with a new address and nodeName", func(t *testing.T) {
			oldM, newM := liveMember(), liveMember()
			newM.Spec.Advertisement = memberv1alpha1.MemberAdvertisement{Address: fixtureReadvertiseAddress, NodeName: fixtureReadvertiseNode}
			if _, err := validator.ValidateUpdate(ctx, oldM, newM); err != nil {
				t.Errorf("expected a re-advertise to be admitted, got %v", err)
			}
		})
		t.Run("rejects clearing a set advertisement", func(t *testing.T) {
			oldM, newM := liveMember(), liveMember()
			newM.Spec.Advertisement = memberv1alpha1.MemberAdvertisement{}
			_, err := validator.ValidateUpdate(ctx, oldM, newM)
			rejected(t, err, "spec.advertisement", "never cleared")
		})
		t.Run("rejects an advertisement with an address but no nodeName", func(t *testing.T) {
			oldM, newM := liveMember(), liveMember()
			newM.Spec.Advertisement = memberv1alpha1.MemberAdvertisement{Address: "10.89.1.220"}
			_, err := validator.ValidateUpdate(ctx, oldM, newM)
			rejected(t, err, "spec.advertisement.nodeName", msgRequired)
		})
		t.Run("rejects an advertisement with a nodeName but no address", func(t *testing.T) {
			oldM, newM := liveMember(), liveMember()
			newM.Spec.Advertisement = memberv1alpha1.MemberAdvertisement{NodeName: "dp1-worker"}
			_, err := validator.ValidateUpdate(ctx, oldM, newM)
			rejected(t, err, "spec.advertisement.address", msgRequired)
		})
	})

	t.Run("rejects each immutable field mutated once", func(t *testing.T) {
		mutations := []struct {
			name   string
			mutate func(*memberv1alpha1.Member)
			path   string
		}{
			{"image", func(m *memberv1alpha1.Member) { m.Spec.Image = "quay.io/openshift/origin-etcd@sha256:deadbeef" }, "spec.image"},
			{"dataDir", func(m *memberv1alpha1.Member) {
				m.Spec.DataDir = "/var/lib/kubelet/etcd-multicluster/cluster1/elsewhere"
			}, "spec.dataDir"},
			{"zone", func(m *memberv1alpha1.Member) { m.Spec.Zone = "us-east-2b" }, "spec.zone"},
			{"memberName", func(m *memberv1alpha1.Member) { m.Spec.MemberName = "cluster1-dp9" }, "spec.memberName"},
			{"quorumName", func(m *memberv1alpha1.Member) { m.Spec.QuorumName = "cluster9" }, "spec.quorumName"},
			{"clientPort", func(m *memberv1alpha1.Member) { m.Spec.ClientPort = 22379 }, "spec.clientPort"},
			{"peerPort", func(m *memberv1alpha1.Member) { m.Spec.PeerPort = 22380 }, "spec.peerPort"},
			{"tls.caSecretName", func(m *memberv1alpha1.Member) { m.Spec.TLS.CASecretName = "cluster9-ca" }, "spec.tls.caSecretName"},
			{"tls.certSecretName", func(m *memberv1alpha1.Member) { m.Spec.TLS.CertSecretName = "cluster1-dp1-tls2" }, "spec.tls.certSecretName"},
		}
		for _, tc := range mutations {
			t.Run(tc.name, func(t *testing.T) {
				oldM, newM := liveMember(), liveMember()
				tc.mutate(newM)
				_, err := validator.ValidateUpdate(ctx, oldM, newM)
				rejected(t, err, tc.path, msgImmutable)
			})
		}

		t.Run("volumeClaimTemplates", func(t *testing.T) {
			t.Run("rejects a resized claim", func(t *testing.T) {
				oldM, newM := pvcBackedMember(), pvcBackedMember()
				bigger := dataClaimTemplate()
				bigger.Spec.Resources.Requests = corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("16Gi")}
				newM.Spec.VolumeClaimTemplates = []memberv1alpha1.MemberVolumeClaimTemplate{bigger}
				_, err := validator.ValidateUpdate(ctx, oldM, newM)
				rejected(t, err, "spec.volumeClaimTemplates", msgImmutable)
			})
			t.Run("rejects dropping the claims for hostPath", func(t *testing.T) {
				oldM, newM := pvcBackedMember(), pvcBackedMember()
				newM.Spec.VolumeClaimTemplates = nil
				newM.Spec.DataDir = fixtureDataDir
				_, err := validator.ValidateUpdate(ctx, oldM, newM)
				rejected(t, err, "spec.volumeClaimTemplates", msgImmutable)
			})
			t.Run("admits an unchanged claim", func(t *testing.T) {
				_, err := validator.ValidateUpdate(ctx, pvcBackedMember(), pvcBackedMember())
				if err != nil {
					t.Errorf("expected an unchanged PVC member to be admitted, got %v", err)
				}
			})
		})
	})

	t.Run("owner provenance", func(t *testing.T) {
		t.Run("accepts an unchanged owner", func(t *testing.T) {
			oldM, newM := liveMember(), liveMember()
			oldM.Spec.Owner = completeOwner()
			newM.Spec.Owner = completeOwner()
			if _, err := validator.ValidateUpdate(ctx, oldM, newM); err != nil {
				t.Errorf("expected an unchanged owner to be admitted, got %v", err)
			}
		})
		t.Run("rejects each owner field mutated once", func(t *testing.T) {
			mutations := []struct {
				name   string
				mutate func(*memberv1alpha1.MemberOwner)
			}{
				{"clusterID", func(o *memberv1alpha1.MemberOwner) { o.ClusterID = fixtureOtherUID }},
				{"namespace", func(o *memberv1alpha1.MemberOwner) { o.Namespace = fixtureOtherNamespace }},
				{"name", func(o *memberv1alpha1.MemberOwner) { o.Name = fixtureOtherQuorum }},
				{"uid", func(o *memberv1alpha1.MemberOwner) { o.UID = fixtureOtherUID }},
			}
			for _, tc := range mutations {
				t.Run(tc.name, func(t *testing.T) {
					oldM, newM := liveMember(), liveMember()
					oldM.Spec.Owner = completeOwner()
					newM.Spec.Owner = completeOwner()
					tc.mutate(&newM.Spec.Owner)
					_, err := validator.ValidateUpdate(ctx, oldM, newM)
					rejected(t, err, pathOwner, msgImmutable)
				})
			}
		})
		t.Run("rejects clearing a set owner", func(t *testing.T) {
			oldM, newM := liveMember(), liveMember()
			oldM.Spec.Owner = completeOwner()
			_, err := validator.ValidateUpdate(ctx, oldM, newM)
			rejected(t, err, pathOwner, msgImmutable)
		})
		t.Run("rejects adding an owner to a Member born without one", func(t *testing.T) {
			oldM, newM := liveMember(), liveMember()
			newM.Spec.Owner = completeOwner()
			_, err := validator.ValidateUpdate(ctx, oldM, newM)
			rejected(t, err, pathOwner, msgImmutable)
		})
	})

	t.Run("snapshot restore (#6)", func(t *testing.T) {
		restored := func() *memberv1alpha1.Member {
			m := liveMember()
			m.Spec.Restore = memberv1alpha1.MemberRestore{SecretName: fixtureRestoreSecret}
			return m
		}
		t.Run("admits an unchanged restore on a re-publish", func(t *testing.T) {
			if _, err := validator.ValidateUpdate(ctx, restored(), restored()); err != nil {
				t.Errorf("expected an unchanged restore to be admitted, got %v", err)
			}
		})
		t.Run("rejects adding a restore to a Member born without one", func(t *testing.T) {
			_, err := validator.ValidateUpdate(ctx, liveMember(), restored())
			rejected(t, err, pathRestore, msgImmutable)
		})
		t.Run("rejects changing the restore secretName", func(t *testing.T) {
			oldM, newM := restored(), restored()
			newM.Spec.Restore.SecretName = fixtureRestoreSecret + "-2"
			_, err := validator.ValidateUpdate(ctx, oldM, newM)
			rejected(t, err, pathRestore, msgImmutable)
		})
		t.Run("rejects clearing the restore", func(t *testing.T) {
			_, err := validator.ValidateUpdate(ctx, restored(), liveMember())
			rejected(t, err, pathRestore, msgImmutable)
		})
	})

	t.Run("effective workload configuration (#15)", func(t *testing.T) {
		configured := func() *memberv1alpha1.Member {
			m := liveMember()
			m.Spec.EffectiveConfig = effectiveConfig()
			return m
		}
		t.Run("admits an unchanged config on a re-publish", func(t *testing.T) {
			// What control does every reconcile; a false reject here breaks
			// the whole system.
			if _, err := validator.ValidateUpdate(ctx, configured(), configured()); err != nil {
				t.Errorf("expected an unchanged effectiveConfig to be admitted, got %v", err)
			}
		})
		t.Run("rejects adding a config to a legacy Member", func(t *testing.T) {
			_, err := validator.ValidateUpdate(ctx, liveMember(), configured())
			rejected(t, err, pathEffectiveConfig, msgImmutable)
		})
		t.Run("rejects clearing a set config", func(t *testing.T) {
			_, err := validator.ValidateUpdate(ctx, configured(), liveMember())
			rejected(t, err, pathEffectiveConfig, msgImmutable)
		})
		t.Run("rejects a tuned change to each field", func(t *testing.T) {
			mutations := []struct {
				name   string
				mutate func(*memberv1alpha1.MemberEffectiveConfig)
			}{
				{"backendQuotaBytes", func(c *memberv1alpha1.MemberEffectiveConfig) { c.BackendQuotaBytes = 4294967296 }},
				{"snapshotCount", func(c *memberv1alpha1.MemberEffectiveConfig) { c.SnapshotCount = 10000 }},
				{"raft timing", func(c *memberv1alpha1.MemberEffectiveConfig) {
					c.HeartbeatIntervalMillis, c.ElectionTimeoutMillis = 100, 1000
				}},
				{"resources", func(c *memberv1alpha1.MemberEffectiveConfig) { c.CPURequestMillis = 500 }},
				{"priority", func(c *memberv1alpha1.MemberEffectiveConfig) { c.PriorityClassName = "site-etcd" }},
				{"logLevel", func(c *memberv1alpha1.MemberEffectiveConfig) { c.LogLevel = "Debug" }},
				{"metricsLevel", func(c *memberv1alpha1.MemberEffectiveConfig) { c.MetricsLevel = "Basic" }},
				{"tlsMinVersion", func(c *memberv1alpha1.MemberEffectiveConfig) { c.TLSMinVersion = "VersionTLS13" }},
				{"tlsCipherSuites", func(c *memberv1alpha1.MemberEffectiveConfig) {
					c.TLSCipherSuites = []string{"TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256"}
				}},
			}
			for _, tc := range mutations {
				t.Run(tc.name, func(t *testing.T) {
					oldM, newM := configured(), configured()
					tc.mutate(newM.Spec.EffectiveConfig)
					_, err := validator.ValidateUpdate(ctx, oldM, newM)
					rejected(t, err, pathEffectiveConfig, msgImmutable)
				})
			}
		})
	})

	t.Run("verified architectures (#15)", func(t *testing.T) {
		restricted := func() *memberv1alpha1.Member {
			m := liveMember()
			m.Spec.VerifiedArchitectures = []string{memberv1alpha1.ArchAMD64, memberv1alpha1.ArchARM64}
			return m
		}
		t.Run("admits an unchanged set on a re-publish", func(t *testing.T) {
			// What control does every reconcile; a false reject here breaks
			// the whole system.
			if _, err := validator.ValidateUpdate(ctx, restricted(), restricted()); err != nil {
				t.Errorf("expected an unchanged verifiedArchitectures to be admitted, got %v", err)
			}
		})
		t.Run("admits a re-publish in another order: the field is a set", func(t *testing.T) {
			oldM, newM := restricted(), restricted()
			newM.Spec.VerifiedArchitectures = []string{memberv1alpha1.ArchARM64, memberv1alpha1.ArchAMD64}
			if _, err := validator.ValidateUpdate(ctx, oldM, newM); err != nil {
				t.Errorf("expected a reordered set to be admitted, got %v", err)
			}
		})
		t.Run("admits an empty list on a Member born without the field", func(t *testing.T) {
			oldM, newM := liveMember(), liveMember()
			newM.Spec.VerifiedArchitectures = []string{}
			if _, err := validator.ValidateUpdate(ctx, oldM, newM); err != nil {
				t.Errorf("expected nil and empty to mean the same unset state, got %v", err)
			}
		})
		t.Run("rejects adding an architecture to a Member born without one", func(t *testing.T) {
			_, err := validator.ValidateUpdate(ctx, liveMember(), restricted())
			rejected(t, err, pathVerifiedArchitectures, msgImmutable)
		})
		t.Run("rejects clearing a set restriction", func(t *testing.T) {
			_, err := validator.ValidateUpdate(ctx, restricted(), liveMember())
			rejected(t, err, pathVerifiedArchitectures, msgImmutable)
		})
		t.Run("rejects changing and growing a set restriction", func(t *testing.T) {
			oldM, newM := restricted(), restricted()
			newM.Spec.VerifiedArchitectures = []string{memberv1alpha1.ArchPPC64LE}
			_, err := validator.ValidateUpdate(ctx, oldM, newM)
			rejected(t, err, pathVerifiedArchitectures, msgImmutable)

			newM.Spec.VerifiedArchitectures = []string{memberv1alpha1.ArchAMD64, memberv1alpha1.ArchARM64, memberv1alpha1.ArchS390X}
			_, err = validator.ValidateUpdate(ctx, oldM, newM)
			rejected(t, err, pathVerifiedArchitectures, msgImmutable)
		})
	})

	t.Run("retention latch", func(t *testing.T) {
		t.Run("admits setting the latch", func(t *testing.T) {
			oldM, newM := liveMember(), liveMember()
			newM.Spec.RetainData = true
			if _, err := validator.ValidateUpdate(ctx, oldM, newM); err != nil {
				t.Errorf("expected setting retainData to be admitted, got %v", err)
			}
		})
		t.Run("admits an unchanged latch, either way", func(t *testing.T) {
			off, on := liveMember(), liveMember()
			on.Spec.RetainData = true
			if _, err := validator.ValidateUpdate(ctx, off, off.DeepCopy()); err != nil {
				t.Errorf("expected an unset latch to stay admitted, got %v", err)
			}
			if _, err := validator.ValidateUpdate(ctx, on, on.DeepCopy()); err != nil {
				t.Errorf("expected a set latch to stay admitted, got %v", err)
			}
		})
		t.Run("rejects clearing the latch", func(t *testing.T) {
			oldM, newM := liveMember(), liveMember()
			oldM.Spec.RetainData = true
			_, err := validator.ValidateUpdate(ctx, oldM, newM)
			rejected(t, err, "spec.retainData", "one-way latch")
		})
	})
}

func TestValidateDelete(t *testing.T) {
	validator := MemberCustomValidator{}
	if _, err := validator.ValidateDelete(context.Background(), liveMember()); err != nil {
		t.Errorf("expected delete to be admitted, got %v", err)
	}
}

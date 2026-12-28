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

// Package v1alpha1 holds the admission webhooks served by the member operator
// on each data plane. ADR-0018 left the projected Member unguarded: every
// invariant that keeps a member safe was control-operator discipline on the
// management cluster, and anything holding the data-plane credential could
// write the CR directly (ADR-0035). IAM answers who; admission answers what.
package v1alpha1

import (
	"context"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-member-operator/pkg/effectiveconfig"
)

// memberGroupKind names Member in the Invalid errors admission returns.
var memberGroupKind = schema.GroupKind{Group: "etcd-multicluster.managed.openshift.io", Kind: "Member"}

// memberlog is for logging in this package.
var memberlog = logf.Log.WithName("member-resource")

// SetupMemberWebhookWithManager registers the webhook for Member in the manager.
func SetupMemberWebhookWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr, &memberv1alpha1.Member{}).
		WithValidator(&MemberCustomValidator{Reader: mgr.GetAPIReader()}).
		Complete()
}

// +kubebuilder:rbac:groups="",resources=namespaces,verbs=get

// The webhook fails closed (failurePolicy Fail) but excludes the
// operator's own namespace: a broken webhook must never block the
// namespace its own bookkeeping — including the certificate Secret —
// lives in. The marker's patch sets that namespaceSelector; the
// namespace is the kustomize overlay's, after the namePrefix.
//
// +kubebuilder:webhook:path=/validate-etcd-multicluster-managed-openshift-io-v1alpha1-member,mutating=false,failurePolicy=fail,sideEffects=None,groups=etcd-multicluster.managed.openshift.io,resources=members,verbs=create;update,versions=v1alpha1,name=vmember-v1alpha1.kb.io,admissionReviewVersions=v1,timeoutSeconds=10,patch=`{"namespaceSelector":{"matchExpressions":[{"key":"kubernetes.io/metadata.name","operator":"NotIn","values":["etcd-multicluster-member-operator"]}]}}`

// MemberCustomValidator validates Member resources on the data plane they
// live on: the projection contract (namespace is the quorum, name is the
// member, TLS secrets named, ports defaulted, a set owner complete and
// naming the quorum, a set restore founding and naming its Secret, an
// effective workload configuration the renderer can launch), immutability
// of everything that pins a member's identity, storage and tuning
// (memberName, quorumName, image, dataDir, volumeClaimTemplates, zone,
// ports, TLS secret names, owner, restore, effectiveConfig,
// verifiedArchitectures — changes
// roll out through member replacement, ADR-0021/ADR-0032), and the
// advertisement grammar of ADR-0036: it may be replaced as a whole, never
// cleared, and always carries both an address and a nodeName. The bootstrap
// fields (initialCluster, initialClusterState, initialClusterToken) stay
// mutable: the control operator writes the completed member list onto a
// pending Member, and freezing them would break bootstrap. The retention
// latch spec.retainData is mutable in one direction only: setting it is
// admitted, clearing it is rejected (#42).
type MemberCustomValidator struct {
	// Reader reads the plane's Namespace, whose ownership labels carry the
	// quorum's name now that the namespace itself is named by the fleet
	// identity (#54, ADR-0049).
	//
	// It must be the manager's API reader, never the cached client: a cache
	// Get starts an informer, which needs list+watch, so a get-only RBAC
	// leaves it unsynced and the admission call blocks until the API server's
	// webhook deadline — every Member create fails with a timeout instead of a
	// verdict. Reading the namespace directly also keeps the plane from
	// caching every Namespace it can see.
	Reader client.Reader
}

// ValidateCreate implements admission.Validator so a webhook will be registered for the type Member.
func (v *MemberCustomValidator) ValidateCreate(ctx context.Context, obj *memberv1alpha1.Member) (admission.Warnings, error) {
	memberlog.Info("Validation for Member upon creation", "name", obj.GetName())
	return nil, v.validateProjection(ctx, obj)
}

// ValidateUpdate implements admission.Validator so a webhook will be registered for the type Member.
func (v *MemberCustomValidator) ValidateUpdate(_ context.Context, oldObj, newObj *memberv1alpha1.Member) (admission.Warnings, error) {
	memberlog.Info("Validation for Member upon update", "name", newObj.GetName())
	if err := validateImmutability(oldObj, newObj); err != nil {
		return nil, err
	}
	if err := validateRetentionLatch(oldObj, newObj); err != nil {
		return nil, err
	}
	return nil, validateAdvertisement(oldObj, newObj)
}

// ValidateDelete implements admission.Validator so a webhook will be registered for the type Member.
func (v *MemberCustomValidator) ValidateDelete(_ context.Context, obj *memberv1alpha1.Member) (admission.Warnings, error) {
	memberlog.Info("Validation for Member upon deletion", "name", obj.GetName())
	return nil, nil
}

// validateNamespaceOwnership checks that a Member sits in a namespace that
// belongs to the quorum it names. The namespace is named by the quorum's fleet
// identity (#54, ADR-0049), so the quorum's own name lives in the namespace's
// ownership labels, which the control operator stamps when it creates the
// namespace: quorum-name must equal spec.quorumName, and when the Member
// carries an owner the quorum-namespace label must agree with it. An
// unlabelled namespace is refused — that is a namespace nobody projected into,
// and a Member dropped there was not written by control.
func (v *MemberCustomValidator) validateNamespaceOwnership(ctx context.Context, obj *memberv1alpha1.Member) *field.Error {
	path := field.NewPath("spec", "quorumName")
	if v.Reader == nil {
		return nil // a validator built without a reader is a create-path unit test
	}
	var ns corev1.Namespace
	if err := v.Reader.Get(ctx, types.NamespacedName{Name: obj.Namespace}, &ns); err != nil {
		return field.Invalid(path, obj.Spec.QuorumName,
			fmt.Sprintf("reading namespace %q: %v", obj.Namespace, err))
	}
	if got := ns.Labels[memberv1alpha1.LabelQuorumName]; got != obj.Spec.QuorumName {
		return field.Invalid(path, obj.Spec.QuorumName,
			fmt.Sprintf("a Member is projected into its quorum's namespace: namespace %q is labelled quorum-name %q", obj.Namespace, got))
	}
	if owner := obj.Spec.Owner.Namespace; owner != "" {
		if got := ns.Labels[memberv1alpha1.LabelQuorumNamespace]; got != owner {
			return field.Invalid(path, obj.Spec.QuorumName,
				fmt.Sprintf("namespace %q is labelled quorum-namespace %q, not the owner's %q", obj.Namespace, got, owner))
		}
	}
	return nil
}

// validateProjection enforces the shape the control operator projects
// (control-operator/internal/controller/project.go): a Member is created
// inside its quorum's namespace, named after its member, with the PKI
// secrets and ports the member pod renders. A Member that violates the
// shape was not written by control and cannot run.
func (v *MemberCustomValidator) validateProjection(ctx context.Context, obj *memberv1alpha1.Member) error {
	var errs field.ErrorList
	if obj.Spec.QuorumName == "" {
		errs = append(errs, field.Required(field.NewPath("spec", "quorumName"), "quorumName is required"))
	} else if err := v.validateNamespaceOwnership(ctx, obj); err != nil {
		errs = append(errs, err)
	}
	if obj.Spec.MemberName == "" {
		errs = append(errs, field.Required(field.NewPath("spec", "memberName"), "memberName is required"))
	} else if obj.Spec.MemberName != obj.Name {
		errs = append(errs, field.Invalid(field.NewPath("spec", "memberName"), obj.Spec.MemberName,
			fmt.Sprintf("a Member is named after its member: memberName must equal metadata.name %q", obj.Name)))
	}
	if obj.Spec.TLS.CASecretName == "" {
		errs = append(errs, field.Required(field.NewPath("spec", "tls", "caSecretName"), "caSecretName is required"))
	}
	if obj.Spec.TLS.CertSecretName == "" {
		errs = append(errs, field.Required(field.NewPath("spec", "tls", "certSecretName"), "certSecretName is required"))
	}
	if obj.Spec.ClientPort == 0 {
		errs = append(errs, field.Invalid(field.NewPath("spec", "clientPort"), obj.Spec.ClientPort,
			"clientPort must not be zero: the API server defaults it to 2379"))
	}
	if obj.Spec.PeerPort == 0 {
		errs = append(errs, field.Invalid(field.NewPath("spec", "peerPort"), obj.Spec.PeerPort,
			"peerPort must not be zero: the API server defaults it to 2380"))
	}
	// The owner is either entirely absent or entirely populated (#53): a
	// partially populated owner names no identifiable EtcdCluster, and the
	// CRD schema rejects it before the webhook sees it — this check keeps
	// direct calls on the validator honest.
	//
	// A snapshot restore is a founding-member-only act (#6): only a member
	// booting a new cluster identity may restore a snapshot — a joining
	// member replicates the cluster's data through Raft catch-up, and a
	// restored joiner would fork the cluster's history. The secretName
	// required check mirrors the owner's: the CRD schema enforces it
	// before the webhook runs, this keeps direct calls honest.
	if obj.Spec.Restore != (memberv1alpha1.MemberRestore{}) {
		restorePath := field.NewPath("spec", "restore")
		if obj.Spec.Restore.SecretName == "" {
			errs = append(errs, field.Required(restorePath.Child("secretName"),
				"secretName is required when restore is set"))
		}
		if obj.Spec.InitialClusterState == "existing" {
			errs = append(errs, field.Invalid(restorePath, obj.Spec.Restore,
				"restore is only for a founding member booting a new cluster identity; a joining member replicates through Raft catch-up"))
		}
	}
	if obj.Spec.Owner != (memberv1alpha1.MemberOwner{}) {
		ownerPath := field.NewPath("spec", "owner")
		if obj.Spec.Owner.ClusterID == "" {
			errs = append(errs, field.Required(ownerPath.Child("clusterID"), "owner.clusterID is required when owner is set"))
		}
		if obj.Spec.Owner.Name != obj.Spec.QuorumName {
			errs = append(errs, field.Invalid(ownerPath.Child("name"), obj.Spec.Owner.Name,
				fmt.Sprintf("owner.name must equal spec.quorumName %q", obj.Spec.QuorumName)))
		}
		if obj.Spec.Owner.Namespace == "" {
			errs = append(errs, field.Required(ownerPath.Child("namespace"), "owner.namespace is required when owner is set"))
		}
		if obj.Spec.Owner.UID == "" {
			errs = append(errs, field.Required(ownerPath.Child("uid"), "owner.uid is required when owner is set"))
		}
	}
	// The effective workload configuration is validated on the same terms
	// the CRD schema states it in CEL (#15): the CRD rejects the same input
	// first; this keeps direct calls on the validator honest, like the
	// owner and restore checks above.
	if cfg := obj.Spec.EffectiveConfig; cfg != nil {
		errs = append(errs, effectiveconfig.Validate(cfg)...)
	}
	// The verified architectures are validated on those same terms (#15):
	// the CRD's set and allowlist rules reject the same input first; this
	// keeps direct calls on the validator honest too.
	errs = append(errs, memberv1alpha1.ValidateVerifiedArchitectures(obj.Spec.VerifiedArchitectures)...)
	if len(errs) == 0 {
		return nil
	}
	return apierrors.NewInvalid(memberGroupKind, obj.Name, errs)
}

// validateImmutability rejects any change to the fields that pin a member's
// identity, placement and storage. Control preserves these values on every
// reconcile (mergeMemberSpec); anything else changing them is not a rollout
// but a corruption of a running member. Changes roll out through member
// replacement (ADR-0021/ADR-0032).
func validateImmutability(oldObj, newObj *memberv1alpha1.Member) error {
	immutable := []struct {
		path    *field.Path
		changed bool
		value   any
		why     string
	}{
		{field.NewPath("spec", "memberName"), oldObj.Spec.MemberName != newObj.Spec.MemberName, newObj.Spec.MemberName,
			"the member's name is its identity in the etcd cluster"},
		{field.NewPath("spec", "quorumName"), oldObj.Spec.QuorumName != newObj.Spec.QuorumName, newObj.Spec.QuorumName,
			"the quorum owns the member and its namespace"},
		{field.NewPath("spec", "image"), oldObj.Spec.Image != newObj.Spec.Image, newObj.Spec.Image,
			"a blanket image change would restart every member at once"},
		{field.NewPath("spec", "dataDir"), oldObj.Spec.DataDir != newObj.Spec.DataDir, newObj.Spec.DataDir,
			"the member's data lives at this path"},
		{field.NewPath("spec", "volumeClaimTemplates"),
			!equality.Semantic.DeepEqual(oldObj.Spec.VolumeClaimTemplates, newObj.Spec.VolumeClaimTemplates), newObj.Spec.VolumeClaimTemplates,
			"storage is fixed for the member's life"},
		{field.NewPath("spec", "zone"), oldObj.Spec.Zone != newObj.Spec.Zone, newObj.Spec.Zone,
			"the zone is part of the member's identity under clusterZone"},
		{field.NewPath("spec", "clientPort"), oldObj.Spec.ClientPort != newObj.Spec.ClientPort, newObj.Spec.ClientPort,
			"the port is part of the member's advertised URLs"},
		{field.NewPath("spec", "peerPort"), oldObj.Spec.PeerPort != newObj.Spec.PeerPort, newObj.Spec.PeerPort,
			"the port is part of the member's advertised URLs"},
		{field.NewPath("spec", "tls", "caSecretName"), oldObj.Spec.TLS.CASecretName != newObj.Spec.TLS.CASecretName, newObj.Spec.TLS.CASecretName,
			"the CA secret names the quorum's PKI"},
		{field.NewPath("spec", "tls", "certSecretName"), oldObj.Spec.TLS.CertSecretName != newObj.Spec.TLS.CertSecretName, newObj.Spec.TLS.CertSecretName,
			"the certificate secret names the member's PKI"},
		{field.NewPath("spec", "owner"), oldObj.Spec.Owner != newObj.Spec.Owner, newObj.Spec.Owner,
			"the owning EtcdCluster identity is fixed for the member's life"},
		{field.NewPath("spec", "restore"), oldObj.Spec.Restore != newObj.Spec.Restore, newObj.Spec.Restore,
			"the restore names the snapshot the member bootstrapped from"},
		{field.NewPath("spec", "effectiveConfig"),
			!equality.Semantic.DeepEqual(oldObj.Spec.EffectiveConfig, newObj.Spec.EffectiveConfig), newObj.Spec.EffectiveConfig,
			"the effective workload configuration is resolved at member creation (#15)"},
		{field.NewPath("spec", "verifiedArchitectures"),
			verifiedArchitecturesChanged(oldObj.Spec.VerifiedArchitectures, newObj.Spec.VerifiedArchitectures),
			newObj.Spec.VerifiedArchitectures,
			"the verified architectures are the member's platform contract, set by the control operator's probe (#15)"},
	}
	var errs field.ErrorList
	for _, f := range immutable {
		if f.changed {
			errs = append(errs, field.Invalid(f.path, f.value,
				fmt.Sprintf("%s is immutable after creation: %s (roll out through member replacement, ADR-0021/ADR-0032)", f.path, f.why)))
		}
	}
	if len(errs) == 0 {
		return nil
	}
	return apierrors.NewInvalid(memberGroupKind, newObj.Name, errs)
}

// verifiedArchitecturesChanged compares the two renders of the immutable
// spec.verifiedArchitectures as the set the field is (#15): a nil and an
// empty list are both unset, and the order of a set never carried
// meaning, so only a value that came or went is a change — a control
// operator that re-publishes its list in another order stays admitted.
func verifiedArchitecturesChanged(oldArchs, newArchs []string) bool {
	if len(oldArchs) == 0 && len(newArchs) == 0 {
		return false
	}
	sortedCopy := func(archs []string) []string {
		out := slices.Clone(archs)
		slices.Sort(out)
		return out
	}
	return !slices.Equal(sortedCopy(oldArchs), sortedCopy(newArchs))
}

// validateRetentionLatch enforces the one-way data-retention latch (#42):
// setting spec.retainData is admitted — the control operator does exactly
// that immediately before deleting the member for an in-place update — but
// clearing it once set is rejected. The latch is a deletion-time contract:
// the successor member created after the deletion adopts the retained data,
// so a cleared latch would promise cleanup the deletion already skipped.
// The field is not part of the immutable set: false to true is the one
// spec transition besides the bootstrap and advertisement writes that a
// running member legitimately receives.
func validateRetentionLatch(oldObj, newObj *memberv1alpha1.Member) error {
	if oldObj.Spec.RetainData && !newObj.Spec.RetainData {
		return apierrors.NewInvalid(memberGroupKind, newObj.Name, field.ErrorList{
			field.Invalid(field.NewPath("spec", "retainData"), newObj.Spec.RetainData,
				"data retention is a one-way latch; the successor member adopts the data"),
		})
	}
	return nil
}

// validateAdvertisement enforces the ADR-0036 grammar: an advertisement is
// either absent (the member is not adopted yet) or complete, and once set
// it may be replaced as a whole — the control operator's re-advertise
// path — but never cleared: etcd's member list carries the peer URL built
// from it and the pod's gate will not start etcd without it.
func validateAdvertisement(oldObj, newObj *memberv1alpha1.Member) error {
	oldAdv, newAdv := oldObj.Spec.Advertisement, newObj.Spec.Advertisement
	if oldAdv == newAdv {
		return nil
	}
	if newAdv == (memberv1alpha1.MemberAdvertisement{}) {
		return apierrors.NewInvalid(memberGroupKind, newObj.Name, field.ErrorList{
			field.Invalid(field.NewPath("spec", "advertisement"), newAdv,
				"spec.advertisement may be replaced by the control operator but never cleared (ADR-0036)"),
		})
	}
	var errs field.ErrorList
	if newAdv.Address == "" {
		errs = append(errs, field.Required(field.NewPath("spec", "advertisement", "address"),
			"address is required when advertisement is set"))
	}
	if newAdv.NodeName == "" {
		errs = append(errs, field.Required(field.NewPath("spec", "advertisement", "nodeName"),
			"nodeName is required when advertisement is set"))
	}
	if len(errs) == 0 {
		return nil
	}
	return apierrors.NewInvalid(memberGroupKind, newObj.Name, errs)
}

# operator — data-plane member operator

The `QuorumMember` operator. It runs on each data plane (member cluster)
and turns one `QuorumMember` object into one running etcd member.

## What it does

- **`QuorumMember` API** (`etcd-multicluster.managed.openshift.io/v1alpha1`): everything needed to run
  one member — quorum and member name, operand image, node name,
  advertised address, client and peer ports, the initial cluster token,
  state (`new`/`existing`) and member list, data directory, and TLS secret
  references.
- **Reconciles a single member Pod**: `hostNetwork`, pinned by
  `nodeSelector` to the member's node, tolerating the control-plane taint,
  with member data on a `hostPath` directory and TLS material mounted from
  Secrets projected by the management-cluster operator.
- **Restart-in-place** on rendered-spec drift (image, ports, TLS refs).
- **Status**: pod name, running image, and conditions.

It makes no cluster-membership decisions. Composition, joins, promotions
and removals belong to the control operator; this operator renders exactly
what the `QuorumMember` asks for.

## Build and test

    make test       # envtest suite
    make api-lint   # kube-api-linter with the openshift/api rule set (must be zero)
    make manifests generate

## Design authority

Decisions live in the parent repository's ADRs (`../docs/adr/`, notably
ADR-0016 for the pod shape and ADR-0020 for API conventions). Priorities
and planned work are tracked as GitLab work items on the
`scuppett/etcd-multicluster-operator` project, not in this repository.

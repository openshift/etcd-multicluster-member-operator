# operator — data-plane member operator

<img align="right" width="112" alt="etcd-multicluster-member-operator icon" src="config/assets/etcd-multicluster-member-operator-icon.png">

The `Member` operator. It runs on each data plane (member cluster)
and turns one `Member` object into one running etcd member.

## What it does

- **`Member` API** (`etcd-multicluster.managed.openshift.io/v1alpha1`): everything needed to run
  one member — quorum and member name, operand image, node name,
  advertised address, client and peer ports, the initial cluster token,
  state (`new`/`existing`) and member list, data directory, and TLS secret
  references.
- **Reconciles a single member Pod**: `hostNetwork`, pinned by
  `nodeSelector` to the member's node (an ordinary worker; no
  control-plane toleration), with member data on a `hostPath` directory and
  TLS material mounted from Secrets projected by the management-cluster
  operator. The default data directory is
  `/var/lib/kubelet/etcd-multicluster/<cluster>/<member>` (node-local fast
  storage on the supported profiles); data under `/var/lib/kubelet` counts
  toward the kubelet's nodefs eviction thresholds.
- **Restart-in-place** on rendered-spec drift (image, ports, TLS refs).
- **Status**: pod name, running image, and conditions.

It makes no cluster-membership decisions. Composition, joins, promotions
and removals belong to the control operator; this operator renders exactly
what the `Member` asks for.

## Build and test

    make test       # envtest suite
    make api-lint   # kube-api-linter with the openshift/api rule set (must be zero)
    make manifests generate

## Design authority

Decisions live in the parent repository's ADRs (`../docs/adr/`, notably
ADR-0016 for the pod shape and ADR-0020 for API conventions). Priorities
and planned work are tracked as GitHub issues on
[`openshift/etcd-multicluster-operator`](https://github.com/openshift/etcd-multicluster-operator/issues), not in this repository.

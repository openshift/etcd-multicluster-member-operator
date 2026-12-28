# member-operator — Agent Guide

> Injected into agent context on **every turn**. Keep edits terse; link out
> instead of expanding. Human guide: `CONTRIBUTING.md`. Superproject
> (`etcd-multicluster-operator`, `../` when checked out as a submodule):
> `../AGENTS.md`, `../DESIGN.md`, `../TESTING.md`, ADRs in `../docs/adr/`.

## Project Identity

Data-plane operator (`etcd-multicluster-member-operator`). It reconciles
single-member `Member` CRs (`etcd-multicluster.managed.openshift.io/v1alpha1`,
namespaced) that `control-operator` projects onto each member cluster, and
runs one etcd pod per Member. Kubebuilder v4 layout, single group.

Agent-first, not agent-only: every change must be understood by the human
who commits it and verified by the gates below.

## Canonical Commands

| Command | Does |
|---|---|
| `make test` | manifests, generate, fmt, vet, then envtest unit tests (`cover.out`, gitignored) |
| `make lint` | `golangci-lint` (`.golangci.yml`) |
| `make api-lint` | OpenShift `kube-api-linter` on `./api/...` (`.golangci-api.yml`); **zero findings** |
| `make manifests generate` | regenerate CRD, RBAC, webhook manifests, deepcopy |
| `make build` | manifests, generate, fmt, vet, then `bin/manager` |
| `bash hack/claude-guard-test.sh` | self-test of the PreToolUse guard |

After editing `*_types.go` or `+kubebuilder` markers: `make manifests generate`.
After editing `*.go`: `make lint-fix`, `make test`.
Containers: `make docker-build CONTAINER_TOOL=podman IMG=...` builds on Red Hat
Hardened Images FIPS builders (ADR-0033; `internal/fips`, `--require-fips`).
`test/e2e` is an unused scaffold; real e2e lives in the superproject
`harness/e2e`. Tier model: `../TESTING.md`.

## Package & Manifest Map

```
cmd/main.go                          manager entry; registers controller + webhook
api/v1alpha1/member_types.go         Member schema (+kubebuilder markers)
api/v1alpha1/groupversion_info.go    group/version registration
internal/controller/                 Member reconciler, pod/PVC/Service builders,
                                     data-wipe init, retained-claim handling
internal/webhook/v1alpha1/           validating webhook + self-managed TLS (certs.go)
internal/fips/  internal/version/    FIPS posture check; version parsing
pkg/effectiveconfig/                 one resolution/validation/flag render of
                                     spec.effectiveConfig (#15) plus its canonical
                                     Identity fingerprint (status.appliedConfigHash),
                                     shared with control (vendored like api/v1alpha1)
pkg/etcdbinary/                      operand binary paths + `etcd --version` parsing
config/{crd,rbac,webhook,manager,default,network-policy,prometheus}/  kustomize bases
config/rbac/control_role.yaml        the remote CONTROL identity's plane access (#18);
                                     GET-only PriorityClass/PVC pre-flights (#15),
                                     mirrored by the superproject kind/manifests copy
config/priorityclass/                member-plane PriorityClass (#15), landed
                                     under its API-contract name by the
                                     patch+replacement in config/default
config/aws/                          zero-IAM contract + access-entry template
config/samples/                      example CRs (editable)
```

`api/v1alpha1` is **vendored by `control-operator`**. Any API edit here needs
`go mod vendor` and `make manifests generate` in `control-operator` (merge this
repo first; see `CONTRIBUTING.md`).

## Generated / Frozen Paths (never hand-edit)

`api/**/zz_generated.deepcopy.go`, `config/crd/bases/*.yaml`,
`config/rbac/role.yaml`, `PROJECT`. Regenerate with `make manifests generate`.
`config/webhook/manifests.yaml` is also generated. `hack/claude-guard.sh`
(wired in `.claude/settings.json`) blocks edits to the first four, `.env` and
`*site.env`, and blocks `git push` and shell reads of `site.env`.
Never remove `// +kubebuilder:scaffold:*` markers.

## Non-Obvious Invariants (things agents get wrong)

- **Spec immutability and admission (ADR-0037).** The webhook
  (`internal/webhook/v1alpha1/member_webhook.go`) self-manages its serving
  certificate (`certs.go`): no `cert-manager` on data planes. It rejects
  in-place change of `spec.image`, `spec.dataDir`, and other identity fields
  (`validateImmutability`), and clearing `spec.advertisement`.
  `spec.effectiveConfig` (#15) is immutable the same way: tuning rolls out
  through member replacement, and a Member without one renders byte-for-byte
  as before (nothing is defaulted into a legacy Member).
  `control-operator`
  owns re-advertise and delete+recreate; never "fix" a rejection by relaxing it.
- **Zero IAM, minimal RBAC (ADR-0046, ADR-0050).** Member pods and this
  operator carry no cloud IAM annotations or credentials (`config/aws/README.md`).
  `config/rbac/role.yaml` has no `nodes` rule, and no standalone privileged or
  root cleaner pod exists. Do not add either.
- **Member-scoped data hygiene and SCC (ADR-0050).** Member pods set no
  `securityContext` (`memberpod_test.go` asserts nil) so admission assigns a
  non-root UID under OpenShift `restricted-v2` / Kubernetes `restricted`. Never
  add `RunAsUser: 0`, `privileged`, or hostPath parent mounts. The `data-wipe`
  init container clears stale founder data once per Member UID and honours
  `retained-from-uid` PVC provenance (`cleanup.go`, `retained_claims.go`).
- **Observed version (ADR-0042).** `status.etcdVersion` comes from the
  `etcd-version` init container's termination message
  (`podEtcdVersion`), is cleared when the pod is absent, and is never derived
  from `spec.image` tags.
- **Applied configuration is observed, never assumed (#15).**
  `status.appliedConfigHash` (with `status.podUID`) is the canonical
  `effectiveconfig.Identity` of the live pod's render, published only when the
  pod matches the current template AND its etcd container/volumes match the
  render structurally AND it is running and ready. It clears on drift, tamper
  or recreation, a legacy Member reports none, and the control roll gate
  requires it — never report it from `Member.spec` or relax the gate.
- Re-fetch before update; reconciliation is idempotent; own children with
  `SetControllerReference`. Log style: capitalised, no trailing period,
  balanced key/value pairs.

## Project API Conventions (binding, ADR-0020)

Authority: ADR-0020 and `../docs/api-review-checklist.md`.

- `make api-lint` passes with zero findings.
- No booleans; `int32`/`int64` only; no `Phase`/`Ref`/`Timestamp` field names.
- Bound every string (`MinLength`/`MaxLength`) and array (`MaxItems`); `+listType`
  on every array; `+kubebuilder:validation:MinProperties=1` on struct types.
- Use CEL `+kubebuilder:validation:XValidation` with `self.matches(...)`, not
  `Pattern`, and for documented field relationships.
- `conditions` first in status; document constraints and enum values; every
  optional field states its "when omitted" behavior.
- ADR notes go below `// + ---` in godoc.
- Wrap external `ObjectMeta`-bearing types in local `{Name, Spec}` structs.

## Work Tracking and Commits (binding)

Priorities, plans, open questions and follow-ups live **only** as work items
in the `etcd-multicluster-operator` superproject issue tracker. Docs and code
comments describe current state and history; a known limitation may be stated
and cited by issue number, but its plan is never written here.
Commits carry no AI attribution footers. Never `git push`; the human closes out.

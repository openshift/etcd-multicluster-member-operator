# Contributing to member-operator

`member-operator` is the data-plane half of the `etcd-multicluster-operator`
project: it reconciles single-member `Member` CRs on each member cluster.
This guide is for people, and for agents working on their behalf. Agents also
read `AGENTS.md`, which is kept short because it is injected on every turn.

## The Critical Rule

**Understand every line you commit.** This project is agent-first, not
agent-only. An agent may draft, refactor and run gates, but the human who
commits is accountable for the change: able to explain why each line exists,
what it does to a running etcd member, and which gate proves it.

- Read the diff before you commit it. If you cannot explain it, do not ship it.
- Commit messages carry **no AI attribution trailers** (`Co-Authored-By:` or
  similar).
- Agents never run `git push`. Publishing is a human step, enforced by
  `hack/claude-guard.sh`.
- Plans, priorities, follow-ups and open questions are work items in the
  `etcd-multicluster-operator` superproject issue tracker, never text in this
  repository. Docs describe current state and history only.

## Local development loop

Requires Go (see `go.mod`), `jq` for the guard hook, and network access the
first time Make downloads `controller-gen`, `setup-envtest` and `golangci-lint`
into `bin/`.

```bash
make manifests generate          # after editing api/ types or +kubebuilder markers
make test                        # fmt, vet and envtest unit tests
make lint                        # golangci-lint
make api-lint                    # kube-api-linter, OpenShift API conventions: zero findings
bash hack/claude-guard-test.sh   # self-test of the Claude Code PreToolUse guard
```

Notes:

- Never hand-edit `api/**/zz_generated.deepcopy.go`, `config/crd/bases/*.yaml`,
  `config/rbac/role.yaml` or `PROJECT`. Change the source markers and
  regenerate. Commit the regenerated output together with its cause.
- Container images build with `make docker-build CONTAINER_TOOL=podman IMG=...`
  on Red Hat Hardened Images FIPS builders (ADR-0033).
- API changes follow the OpenShift API conventions (ADR-0020); the binding
  rules are summarised in `AGENTS.md`.
- Use Conventional Commit subjects and cite the issue, for example
  `fix(webhook): reject advertisement clear (#54)`.

## Cross-repository coupling and merge order

The superproject pins `member-operator` and `control-operator` as submodules,
and `control-operator` **vendors** `member-operator/api/v1alpha1`. When one
change spans repositories, merge in this order:

1. **`member-operator` first.** Land the API or behavior change on `main`
   here, with `make manifests generate` output committed.
2. **`control-operator` second.** Re-vendor the merged API (`go mod vendor`),
   run `make manifests generate` there, and merge.
3. **The superproject third.** Bump both submodule pointers to the **merged
   `main` SHAs**, never to an unmerged branch tip, and close the work item
   with `Closes #N` in the superproject pull request.

If a change touches no API type, only step 1 and the pointer bump apply. The
pull request template (`.github/PULL_REQUEST_TEMPLATE.md`) asks
for the superproject issue, the regeneration check, the vendor impact and the
Tier 1 gate output.

## Verification tiers

The full policy is `../TESTING.md` in the superproject; in short:

| Tier | What | When |
|---|---|---|
| 1 | Standing submodule gates: `make test`, `make lint`, `make api-lint` | every branch and batch |
| 2 | Targeted kind suites for the behavior you changed | before asking for merge, when behavior changed |
| 3 | Merge-batch gauntlet across the whole system | once per merge batch, by the superproject |

Paste the Tier 1 output into the pull request. If a gate cannot run on your
host, say so and say which, rather than omitting it.

## Summary

<!-- What changed and why, in two or three sentences. -->

## Superproject issue

Part of openshift/etcd-multicluster-operator#<number>

<!-- Not "Closes": the superproject pull request closes the work item. -->

<!-- Merge order: member-operator first, control-operator (re-vendor) second,
     superproject submodule-pointer bump (merged main SHAs only) third. -->

## Generated files

- [ ] `make manifests generate` run; CRD, RBAC and deepcopy diffs are committed and nothing generated was hand-edited
- [ ] No change under `api/`, or `make api-lint` reports zero findings

## `control-operator` vendor impact

<!-- api/v1alpha1 is vendored by control-operator. Pick one. -->

- [ ] No API change; control-operator is unaffected
- [ ] API change; control-operator pull request (re-vendor + `make manifests generate`): <link>

## Tier 1 gates

<!-- Paste the tail of each command's output. -->

`make test`:

```
```

`make lint`:

```
```

`make api-lint`:

```
```

`bash hack/claude-guard-test.sh`:

```
```

## Checklist

- [ ] I understand every line in this change (agent-assisted or not)
- [ ] Commit messages carry no AI attribution trailers
- [ ] Docs describe current state only; plans live in superproject work items

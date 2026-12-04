#!/usr/bin/env bash
# Table-driven self-test for hack/claude-guard.sh.
#   bash hack/claude-guard-test.sh
set -uo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
root="$(cd "$here/.." && pwd -P)"
guard="$here/claude-guard.sh"

command -v jq >/dev/null 2>&1 || {
  echo "jq is required" >&2
  exit 1
}

pass=0
fail=0

# expect <allow|block> <label> <raw stdin>
expect() {
  local want="$1" label="$2" payload="$3" rc wantrc
  [[ "$want" == allow ]] && wantrc=0 || wantrc=2
  printf '%s' "$payload" | bash "$guard" >/dev/null 2>&1
  rc=$?
  if [[ "$rc" -eq "$wantrc" ]]; then
    pass=$((pass + 1))
    printf 'ok    %-6s %s\n' "$want" "$label"
  else
    fail=$((fail + 1))
    printf 'FAIL  %-6s %s (exit %s, want %s)\n' "$want" "$label" "$rc" "$wantrc"
  fi
}

# file <allow|block> <tool> <path-key> <path>
file() {
  expect "$1" "$2 $4" "$(jq -nc --arg t "$2" --arg k "$3" --arg p "$4" \
    '{tool_name:$t, tool_input:{($k):$p}}')"
}

# cmd <allow|block> <command>
cmd() {
  expect "$1" "Bash: $2" "$(jq -nc --arg c "$2" '{tool_name:"Bash", tool_input:{command:$c}}')"
}

# --- file edits: allowed
file allow Edit file_path AGENTS.md
file allow Edit file_path internal/controller/foo.go
file allow Write file_path "$root/internal/controller/foo.go"
file allow Edit file_path api/v1alpha1/member_types.go
file allow Edit file_path config/rbac/member_viewer_role.yaml
file allow Edit file_path config/samples/etcd-multicluster_v1alpha1_member.yaml
file allow Edit file_path hack/boilerplate.go.txt
file allow Write file_path /tmp/outside-the-repo.txt

# --- file edits: blocked generated / frozen paths
file block Edit file_path api/v1alpha1/zz_generated.deepcopy.go
file block Write file_path "$root/api/v1alpha1/zz_generated.deepcopy.go"
file block MultiEdit file_path ./api/v1alpha1/zz_generated.deepcopy.go
file block Edit file_path internal/../api/v1alpha1/zz_generated.deepcopy.go
file block Edit file_path config/crd/bases/etcd-multicluster.managed.openshift.io_members.yaml
file block Write file_path config/crd/bases/etcd.openshift.io_members.yaml
file block Edit file_path config/rbac/role.yaml
file block Edit file_path PROJECT
file block NotebookEdit notebook_path "$root/PROJECT"

# --- file edits: blocked environment files
file block Edit file_path .env
file block Write file_path deploy/site.env
file block Write file_path "$root/site.env"

# --- bash: allowed
cmd allow "make test"
cmd allow "make manifests generate"
cmd allow "go vet ./..."
cmd allow "git status"
cmd allow "git diff HEAD~1"
cmd allow "git -c commit.gpgsign=false commit -m 'docs(agents): add guard'"
cmd allow "git commit -m 'document why push is gated'"
cmd allow "git log --oneline | head -5"
cmd allow "cat README.md"
cmd allow "bash hack/claude-guard-test.sh"

# --- bash: blocked
cmd block "git push"
cmd block "git push origin main"
cmd block "git -C member-operator push --force"
cmd block "make test && git push origin HEAD"
cmd block "cat site.env"
cmd block "cat ../env/site.env | head"
cmd block "source ./site.env"
cmd block ". ./site.env"
cmd block "grep AWS site.env"
cmd block "while read l; do echo \$l; done < site.env"

# --- malformed input fails closed
expect block "empty stdin" ""
expect block "not JSON" "this is not json"
expect block "truncated JSON" '{"tool_name":"Bash","tool_input":{'
expect block "JSON array" '[]'
# a well-formed call for a tool the guard does not police passes
expect allow "unrelated tool" '{"tool_name":"Read","tool_input":{"file_path":"PROJECT"}}'

echo
echo "passed: $pass  failed: $fail"
[[ "$fail" -eq 0 ]]

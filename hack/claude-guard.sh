#!/usr/bin/env bash
# Claude Code PreToolUse guard for member-operator.
#
# Reads the hook JSON on stdin and exits 2 (block, message on stderr) when a
# tool call would
#   - hand-edit a generated or frozen file (regenerate it instead),
#   - touch a .env / *site.env file,
#   - run `git push` (publishing is a human / closeout step), or
#   - read a *site.env file through the shell.
# Malformed input fails closed. Everything else exits 0.
#
# This is a guardrail against accidents, not a security boundary: it matches
# the common spellings of each action, not every shell construct.
#
# Self-test: bash hack/claude-guard-test.sh
set -uo pipefail

block() {
  echo "claude-guard: $*" >&2
  exit 2
}

command -v jq >/dev/null 2>&1 || block "jq is required to evaluate hook input (failing closed)"

input="$(cat)"
printf '%s' "$input" | jq -e 'type == "object"' >/dev/null 2>&1 ||
  block "hook input is not a JSON object (failing closed)"

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"

tool="$(printf '%s' "$input" | jq -r '.tool_name // empty')" ||
  block "could not read tool_name (failing closed)"

# normalize prints path relative to the repository root, resolving "." and
# ".." lexically; paths outside the repository come back starting with "../".
normalize() {
  local p="$1"
  [[ "$p" == /* ]] || p="$root/$p"
  realpath -m --relative-to="$root" -- "$p"
}

check_file() {
  local raw="$1" rel base
  [[ -n "$raw" ]] || return 0
  rel="$(normalize "$raw")" || block "could not normalize path: $raw (failing closed)"
  base="${rel##*/}"

  # api/*/ and api/*/*/ are both listed deliberately: they document intent.
  # shellcheck disable=SC2221,SC2222
  case "$rel" in
    api/*/zz_generated.*.go | api/*/*/zz_generated.*.go | config/crd/bases/* | config/rbac/role.yaml | PROJECT)
      block "run 'make manifests generate' instead of hand-editing generated file: $rel"
      ;;
  esac
  case "$base" in
    .env | *site.env)
      block "refusing to modify environment/site binding file: $rel"
      ;;
  esac
}

case "$tool" in
  Edit | Write | MultiEdit | NotebookEdit)
    path="$(printf '%s' "$input" | jq -r '.tool_input.file_path // .tool_input.notebook_path // empty')" ||
      block "could not read tool_input path (failing closed)"
    check_file "$path"
    ;;
  Bash)
    cmd="$(printf '%s' "$input" | jq -r '.tool_input.command // empty')" ||
      block "could not read tool_input.command (failing closed)"

    # git [-C dir] [-c k=v] [--opt] push
    git_push='(^|[;&|(`[:space:]])git([[:space:]]+(-[Cc][[:space:]]+[^[:space:]]+|--[^[:space:]]+))*[[:space:]]+push([[:space:]]|$|[;&|)])'
    if [[ "$cmd" =~ $git_push ]]; then
      block "git push is reserved for the human/closeout gate; commit locally and stop"
    fi

    # a reader verb followed (same simple command) by a site.env path, or a
    # shell redirect from one
    read_verbs='(cat|source|\.|less|more|head|tail|bat|nl|grep|awk|sed|cp|strings|xxd|od)'
    site_read="(^|[;&|(\`[:space:]])${read_verbs}[[:space:]]+[^;&|]*site\\.env|<[[:space:]]*[^[:space:];&|]*site\\.env"
    if [[ "$cmd" =~ $site_read ]]; then
      block "reading a site.env file is not allowed; ask the human for the values you need"
    fi
    ;;
esac

exit 0

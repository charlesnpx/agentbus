#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
VERSION=$(tr -d '[:space:]' <"$ROOT/VERSION")
TAG=${1:-${RELEASE_TAG:-}}
HEAD_TAG=""

if [[ -z "$TAG" ]]; then
  TAG=$(git -C "$ROOT" describe --tags --exact-match 2>/dev/null || true)
else
  HEAD_TAG=$(git -C "$ROOT" describe --tags --exact-match 2>/dev/null || true)
  if [[ "$HEAD_TAG" != "$TAG" ]]; then
    if [[ -z "$HEAD_TAG" ]]; then
      printf 'release-check: current HEAD is not exactly requested tag %s\n' "$TAG" >&2
    else
      printf 'release-check: current HEAD is exactly tag %s, not requested tag %s\n' "$HEAD_TAG" "$TAG" >&2
    fi
    exit 1
  fi
fi

if [[ -z "$TAG" ]]; then
  printf 'release-check: no tag supplied and current commit is not exactly tagged\n' >&2
  printf 'usage: scripts/release-check.sh v%s\n' "$VERSION" >&2
  exit 2
fi

EXPECTED_TAG="v$VERSION"
if [[ "$TAG" != "$EXPECTED_TAG" ]]; then
  printf 'release-check: tag mismatch: got %s, want %s from VERSION\n' "$TAG" "$EXPECTED_TAG" >&2
  exit 1
fi

sha256_file() {
  local path=$1
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum -- "$path" | awk '{print $1}'
    return
  fi
  if command -v shasum >/dev/null 2>&1; then
    shasum -a 256 -- "$path" | awk '{print $1}'
    return
  fi
  printf 'release-check: sha256sum or shasum is required to verify staged files\n' >&2
  return 2
}

decode_installer_json() {
  local expected_operation=$1
  local raw
  raw=$(cat)

  if command -v python3 >/dev/null 2>&1; then
    printf '%s' "$raw" | EXPECTED_OPERATION=$expected_operation python3 -c '
import hashlib
import json
import os
import sys

raw = sys.stdin.read()

def fail(message):
    print(f"release-check: installer stdout failed JSON validation: {message}", file=sys.stderr)
    sys.exit(1)

try:
    doc = json.loads(raw)
except json.JSONDecodeError as exc:
    fail(f"not a single JSON document: {exc}")

if not isinstance(doc, dict):
    fail("top-level value is not an object")
expected_operation = os.environ["EXPECTED_OPERATION"]
if doc.get("schema") != 1:
    fail("schema=%r, want 1" % (doc.get("schema"),))
if doc.get("name") != "agentbus":
    fail("name=%r, want agentbus" % (doc.get("name"),))
if doc.get("kind") != "delegated":
    fail("kind=%r, want delegated" % (doc.get("kind"),))
if doc.get("operation") != expected_operation:
    fail("operation=%r, want %s" % (doc.get("operation"), expected_operation))

targets = doc.get("targets")
if not isinstance(targets, dict):
    fail("targets is not an object")
for target in ("tools", "claude", "codex", "agy"):
    target_doc = targets.get(target)
    if not isinstance(target_doc, dict):
        fail(f"targets.{target} is not an object")
    files = target_doc.get("files")
    if not isinstance(files, list) or not files:
        fail(f"targets.{target}.files[0] is missing")
    for index, file_doc in enumerate(files):
        if not isinstance(file_doc, dict):
            fail(f"targets.{target}.files[{index}] is not an object")
        path = file_doc.get("path")
        if not isinstance(path, str) or not path:
            fail(f"targets.{target}.files[{index}].path is missing")
        sha256 = file_doc.get("sha256")
        if not isinstance(sha256, str) or not sha256:
            fail(f"targets.{target}.files[{index}].sha256 is missing")
        if not os.path.isfile(path):
            fail(f"staged file missing for targets.{target}.files[{index}]: {path}")
        try:
            with open(path, "rb") as staged_file:
                digest = hashlib.sha256()
                for chunk in iter(lambda: staged_file.read(1024 * 1024), b""):
                    digest.update(chunk)
                actual = digest.hexdigest()
        except OSError as exc:
            fail(f"cannot hash staged {target} file {path}: {exc}")
        if actual != sha256:
            fail(f"staged hash mismatch for targets.{target}.files[{index}] {path}: got {actual}, want {sha256}")

version = doc.get("version")
if not isinstance(version, str) or not version:
    fail("version is missing")
print(version)
'
    return
  fi

  if command -v jq >/dev/null 2>&1; then
    local version target index path expected actual
    if ! version=$(printf '%s' "$raw" | jq -er -s --arg operation "$expected_operation" '
      def fail($message): error("release-check: installer stdout failed JSON validation: " + $message);
      if length != 1 then fail("not a single JSON document") else .[0] end
      | if type != "object" then fail("top-level value is not an object") else . end
      | if .schema != 1 then fail("schema mismatch") else . end
      | if .name != "agentbus" then fail("name mismatch") else . end
      | if .kind != "delegated" then fail("kind mismatch") else . end
      | if .operation != $operation then fail("operation mismatch") else . end
      | if (.targets | type) != "object" then fail("targets is not an object") else . end
      | reduce ["tools", "claude", "codex", "agy"][] as $target (.;
          if (.targets[$target] | type) != "object" then fail("targets." + $target + " is not an object")
          elif (.targets[$target].files | type) != "array" or (.targets[$target].files | length) < 1 then fail("targets." + $target + ".files[0] is missing")
          elif any(.targets[$target].files[]; (type != "object") or (.path | type) != "string" or .path == "") then fail("targets." + $target + ".files has a missing path")
          elif any(.targets[$target].files[]; (type != "object") or (.sha256 | type) != "string" or .sha256 == "") then fail("targets." + $target + ".files has a missing sha256")
          else . end)
      | if (.version | type) != "string" or .version == "" then fail("version is missing") else .version end
    '); then
      return 1
    fi
    while IFS=$'\t' read -r target index path expected; do
      if [[ ! -f "$path" ]]; then
        printf 'release-check: staged file missing for targets.%s.files[%s]: %s\n' "$target" "$index" "$path" >&2
        return 1
      fi
      actual=$(sha256_file "$path") || return
      if [[ "$actual" != "$expected" ]]; then
        printf 'release-check: staged hash mismatch for targets.%s.files[%s] %s: got %s, want %s\n' \
          "$target" "$index" "$path" "$actual" "$expected" >&2
        return 1
      fi
    done < <(printf '%s' "$raw" | jq -r '["tools", "claude", "codex", "agy"][] as $target | .targets[$target].files | to_entries[] | [$target, (.key | tostring), .value.path, .value.sha256] | @tsv')
    printf '%s\n' "$version"
    return
  fi

  printf 'release-check: python3 or jq is required to validate installer JSON output\n' >&2
  return 2
}

decode_cli_version() {
  local raw
  raw=$(cat)

  if command -v python3 >/dev/null 2>&1; then
    printf '%s' "$raw" | python3 -c '
import json
import sys

raw = sys.stdin.read()

def fail(message):
    print(f"release-check: CLI stdout failed JSON validation: {message}", file=sys.stderr)
    sys.exit(1)

try:
    doc = json.loads(raw)
except json.JSONDecodeError as exc:
    fail(f"not a single JSON document: {exc}")

version = doc.get("version") if isinstance(doc, dict) else None
if not isinstance(version, str) or not version:
    fail("version is missing")
print(version)
'
    return
  fi

  if command -v jq >/dev/null 2>&1; then
    local version
    if ! version=$(printf '%s' "$raw" | jq -er -s '
      def fail($message): error("release-check: CLI stdout failed JSON validation: " + $message);
      if length != 1 then fail("not a single JSON document") else .[0] end
      | if type != "object" then fail("top-level value is not an object") else . end
      | if (.version | type) != "string" or .version == "" then fail("version is missing") else .version end
    '); then
      return 1
    fi
    printf '%s\n' "$version"
    return
  fi

  printf 'release-check: python3 or jq is required to validate CLI JSON output\n' >&2
  return 2
}

STAGE=$(mktemp -d "${TMPDIR:-/tmp}/agentbus-release-check.XXXXXX")
cleanup() {
  rm -rf -- "$STAGE"
}
trap cleanup EXIT

INSTALL_JSON=$("$ROOT/install-skill.sh" --install --target all --json --install-root "$STAGE")
INSTALL_VERSION=$(printf '%s' "$INSTALL_JSON" | decode_installer_json "install")
if [[ "$INSTALL_VERSION" != "$VERSION" ]]; then
  printf 'release-check: installer version mismatch: got %s, want %s\n' "$INSTALL_VERSION" "$VERSION" >&2
  exit 1
fi

BIN="$STAGE/.local/bin/agentbus"
if [[ ! -x "$BIN" ]]; then
  printf 'release-check: staged binary missing or not executable: %s\n' "$BIN" >&2
  exit 1
fi

CLI_JSON=$("$BIN" version --json)
CLI_VERSION=$(printf '%s' "$CLI_JSON" | decode_cli_version)
if [[ "$CLI_VERSION" != "$VERSION" ]]; then
  printf 'release-check: CLI version mismatch: got %s, want %s\n' "$CLI_VERSION" "$VERSION" >&2
  exit 1
fi

printf 'release-check: ok tag=%s version=%s\n' "$TAG" "$VERSION"

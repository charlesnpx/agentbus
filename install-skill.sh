#!/usr/bin/env bash
set -euo pipefail

NAME="agentbus"
SCHEMA="1"
OPERATION=""
TARGET="all"
INSTALL_ROOT_ARG=""
WARNINGS_JSON=""

die() {
  printf 'agentbus installer: %s\n' "$*" >&2
  exit 2
}

script_dir() {
  local source_dir
  source_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
  printf '%s\n' "$source_dir"
}

REPO_ROOT=$(script_dir)
VERSION_FILE="$REPO_ROOT/VERSION"

if [[ ! -f "$VERSION_FILE" ]]; then
  die "VERSION file not found at $VERSION_FILE"
fi

VERSION=$(tr -d '[:space:]' <"$VERSION_FILE")
if [[ -z "$VERSION" ]]; then
  die "VERSION file is empty"
fi

json_escape() {
  local value=$1
  value=${value//\\/\\\\}
  value=${value//\"/\\\"}
  value=${value//$'\n'/\\n}
  value=${value//$'\r'/\\r}
  value=${value//$'\t'/\\t}
  printf '%s' "$value"
}

add_warning() {
  local escaped
  escaped=$(json_escape "$1")
  if [[ -n "$WARNINGS_JSON" ]]; then
    WARNINGS_JSON="$WARNINGS_JSON,"
  fi
  WARNINGS_JSON="$WARNINGS_JSON\"$escaped\""
}

set_operation() {
  local next=$1
  if [[ -n "$OPERATION" ]]; then
    die "exactly one operation flag is allowed"
  fi
  OPERATION=$next
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --plan)
      set_operation "plan"
      shift
      ;;
    --install)
      set_operation "install"
      shift
      ;;
    --uninstall)
      set_operation "uninstall"
      shift
      ;;
    --target)
      [[ $# -ge 2 ]] || die "--target requires claude, codex, agy, tools, or all"
      TARGET=$2
      shift 2
      ;;
    --json)
      shift
      ;;
    --install-root)
      [[ $# -ge 2 ]] || die "--install-root requires an absolute path"
      INSTALL_ROOT_ARG=$2
      shift 2
      ;;
    -h|--help)
      printf 'Usage: %s [--plan|--install|--uninstall] --target claude|codex|agy|tools|all [--json] [--install-root <abs>]\n' "$0" >&2
      exit 0
      ;;
    *)
      die "unknown flag: $1"
      ;;
  esac
done

if [[ -z "$OPERATION" ]]; then
  OPERATION="install"
fi

case "$TARGET" in
  claude|codex|agy|tools|all) ;;
  *) die "--target must be claude, codex, agy, tools, or all" ;;
esac

if [[ -n "$INSTALL_ROOT_ARG" && "$INSTALL_ROOT_ARG" != /* ]]; then
  die "--install-root must be absolute"
fi

canonical_existing_dir() {
  local dir=$1
  (cd -- "$dir" && pwd -P)
}

trim_trailing_slash() {
  local path=$1
  while [[ "$path" != "/" && "$path" == */ ]]; do
    path=${path%/}
  done
  printf '%s\n' "$path"
}

resolve_root() {
  local root
  if [[ -n "$INSTALL_ROOT_ARG" ]]; then
    root=$INSTALL_ROOT_ARG
    if [[ "$OPERATION" == "install" ]]; then
      mkdir -p -- "$root"
      canonical_existing_dir "$root"
      return
    fi
    if [[ -d "$root" ]]; then
      canonical_existing_dir "$root"
      return
    fi
    trim_trailing_slash "$root"
    return
  fi

  [[ -n "${HOME:-}" ]] || die "HOME is not set"
  [[ "$HOME" == /* ]] || die "HOME must be absolute"
  if [[ -d "$HOME" ]]; then
    canonical_existing_dir "$HOME"
    return
  fi
  trim_trailing_slash "$HOME"
}

ROOT=$(resolve_root)
SKILL_SRC="$REPO_ROOT/skills/agentbus/SKILL.md"

case "$TARGET" in
  all) TARGETS=(tools claude codex agy) ;;
  *) TARGETS=("$TARGET") ;;
esac

target_path() {
  local codex_home
  case "$1" in
    tools)
      printf '%s\n' "$ROOT/.local/bin/agentbus"
      ;;
    claude)
      printf '%s\n' "$ROOT/.claude/skills/agentbus/SKILL.md"
      ;;
    codex)
      if [[ -z "$INSTALL_ROOT_ARG" && -n "${CODEX_HOME:-}" ]]; then
        codex_home=$CODEX_HOME
        [[ "$codex_home" == /* ]] || die "CODEX_HOME must be absolute"
        codex_home=$(trim_trailing_slash "$codex_home")
        printf '%s/skills/agentbus/SKILL.md\n' "$codex_home"
      else
        printf '%s\n' "$ROOT/.codex/skills/agentbus/SKILL.md"
      fi
      ;;
    agy)
      printf '%s\n' "$ROOT/.gemini/config/skills/agentbus/SKILL.md"
      ;;
  esac
}

TARGET_PATHS=()
TARGET_SHAS=()
for ((i = 0; i < ${#TARGETS[@]}; i++)); do
  path=$(target_path "${TARGETS[$i]}")
  TARGET_PATHS[$i]=$path
  TARGET_SHAS[$i]=""
done

sha256_file() {
  local path=$1
  if command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$path" | awk '{print $1}'
    return
  fi
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$path" | awk '{print $1}'
    return
  fi
  die "sha256 tool not found; install shasum or sha256sum"
}

build_agentbus() {
  local output=$1
  local err_file
  command -v go >/dev/null 2>&1 || die "no prebuilt release binary was available and go executable not found"
  err_file=$(mktemp "${TMPDIR:-/tmp}/agentbus-build.XXXXXX")
  rm -f -- "$output"
  mkdir -p -- "$(dirname -- "$output")"

  if (
    cd -- "$REPO_ROOT"
    go build -mod=readonly -trimpath -ldflags "-X main.version=$VERSION" -o "$output" ./cmd/agentbus
  ) 2>"$err_file"; then
    rm -f -- "$err_file"
    return
  fi

  printf 'agentbus installer: go build failed\n' >&2
  sed 's/^/go build: /' "$err_file" >&2
  rm -f -- "$err_file"
  exit 1
}

RELEASE_BASE_URL=${AGENTBUS_RELEASE_BASE_URL:-https://github.com/charlesnpx/agentbus/releases/download}
INSTALL_FROM=${AGENTBUS_INSTALL_FROM:-auto}

release_asset_name() {
  local os arch
  case "$(uname -s)" in
    Darwin) os=Darwin ;;
    Linux) os=Linux ;;
    *) return 1 ;;
  esac
  case "$(uname -m)" in
    arm64|aarch64) arch=arm64 ;;
    x86_64|amd64) arch=x86_64 ;;
    *) return 1 ;;
  esac
  printf '%s_%s_%s.tar.gz\n' "$NAME" "$os" "$arch"
}

fetch_url() {
  local url=$1
  local output=$2
  if command -v curl >/dev/null 2>&1; then
    curl -fsSL --retry 2 -o "$output" "$url"
    return
  fi
  if command -v wget >/dev/null 2>&1; then
    wget -q -O "$output" "$url"
    return
  fi
  return 1
}

# Prints a reason on stderr and returns non-zero when no verified release
# binary could be installed, so the caller can fall back to a source build.
download_agentbus() {
  local output=$1
  local asset work base expected actual
  asset=$(release_asset_name) || { printf 'unsupported platform %s/%s\n' "$(uname -s)" "$(uname -m)" >&2; return 1; }
  work=$(mktemp -d "${TMPDIR:-/tmp}/agentbus-release.XXXXXX")
  base="$RELEASE_BASE_URL/v$VERSION"
  if ! fetch_url "$base/checksums.txt" "$work/checksums.txt" 2>/dev/null; then
    printf 'could not download %s/checksums.txt\n' "$base" >&2
    rm -rf -- "$work"
    return 1
  fi
  if ! fetch_url "$base/$asset" "$work/$asset" 2>/dev/null; then
    printf 'could not download %s/%s\n' "$base" "$asset" >&2
    rm -rf -- "$work"
    return 1
  fi
  expected=$(awk -v name="$asset" '$2 == name {print $1}' "$work/checksums.txt")
  actual=$(sha256_file "$work/$asset")
  if [[ -z "$expected" || "$expected" != "$actual" ]]; then
    rm -rf -- "$work"
    die "checksum mismatch for $asset from $base"
  fi
  if ! tar -xzf "$work/$asset" -C "$work" "$NAME" 2>/dev/null || [[ ! -f "$work/$NAME" ]]; then
    rm -rf -- "$work"
    die "release archive $asset did not contain $NAME"
  fi
  rm -f -- "$output"
  mkdir -p -- "$(dirname -- "$output")"
  mv -- "$work/$NAME" "$output"
  chmod 0755 "$output"
  rm -rf -- "$work"
}

install_agentbus() {
  local output=$1
  local reason
  case "$INSTALL_FROM" in
    source)
      build_agentbus "$output"
      ;;
    release)
      download_agentbus "$output" || die "release download failed"
      ;;
    auto)
      local status=0
      reason=$(download_agentbus "$output" 2>&1) || status=$?
      case "$status" in
        0) ;;
        1)
          add_warning "prebuilt release binary unavailable ($reason); built from source"
          build_agentbus "$output"
          ;;
        *)
          printf '%s\n' "$reason" >&2
          exit "$status"
          ;;
      esac
      ;;
    *)
      die "AGENTBUS_INSTALL_FROM must be auto, release, or source"
      ;;
  esac
}

live_install_root() {
  [[ -n "${HOME:-}" && "$HOME" == /* && -d "$HOME" ]] || return 1
  canonical_existing_dir "$HOME"
}



report_live_daemon_upgrade() {
  local tool_path=$1
  local live_root
  live_root=$(live_install_root) || return 0
  # mise-en-place invokes delegated installers with a temporary
  # --install-root, then copies the staged file into the live destination.
  # Signalling from that staged invocation would target the wrong binary.
  [[ "$ROOT" == "$live_root" ]] || return 0

  local pids pid command matched=0
  pids=$(pgrep -f '[a]gentbus[[:space:]]+serve([[:space:]]|$)' 2>/dev/null || true)
  for pid in $pids; do
    [[ "$pid" =~ ^[0-9]+$ ]] || continue
    command=$(ps -p "$pid" -o command= 2>/dev/null || true)
    command=${command#"${command%%[![:space:]]*}"}
    if [[ "$command" != "$tool_path serve" && "$command" != "$tool_path serve "* ]]; then
      continue
    fi
    matched=1
    add_warning "running agentbus daemon (pid $pid) will drain accepted work and exit when its binary becomes stale; the next ordinary client can start the selected binary"
  done
  if [[ $matched -eq 0 ]]; then
    add_warning "no matching running agentbus daemon found at $tool_path"
  fi
}

install_skill() {
  local dest=$1
  [[ -f "$SKILL_SRC" ]] || die "skill source not found: $SKILL_SRC"
  mkdir -p -- "$(dirname -- "$dest")"
  cp -- "$SKILL_SRC" "$dest"
  chmod 0644 "$dest"
}

uninstall_skill() {
  local path=$1
  rm -rf -- "$(dirname -- "$path")"
}

case "$OPERATION" in
  plan)
    ;;
  install|uninstall)
    for ((i = 0; i < ${#TARGETS[@]}; i++)); do
      name=${TARGETS[$i]}
      path=${TARGET_PATHS[$i]}
      if [[ "$OPERATION" == "install" ]]; then
        if [[ "$name" == "tools" ]]; then
          install_agentbus "$path"
          report_live_daemon_upgrade "$path"
        else
          install_skill "$path"
        fi
        sha=$(sha256_file "$path")
        [[ -n "$sha" ]] || die "failed to compute sha256 for $path"
        TARGET_SHAS[$i]=$sha
      elif [[ "$name" == "tools" ]]; then
        rm -f -- "$path"
      else
        uninstall_skill "$path"
      fi
    done
    ;;
  *)
    die "unsupported operation: $OPERATION"
    ;;
esac

print_warnings() {
  printf '[%s]' "$WARNINGS_JSON"
}

print_file() {
  local path=$1
  local sha=${2:-}
  printf '{"path":"%s"' "$(json_escape "$path")"
  if [[ -n "$sha" ]]; then
    printf ',"sha256":"%s"' "$(json_escape "$sha")"
  fi
  printf '}'
}

print_targets() {
  local i
  printf '{'
  for ((i = 0; i < ${#TARGETS[@]}; i++)); do
    if [[ $i -gt 0 ]]; then
      printf ','
    fi
    printf '"%s":{"files":[' "$(json_escape "${TARGETS[$i]}")"
    print_file "${TARGET_PATHS[$i]}" "${TARGET_SHAS[$i]}"
    printf ']}'
  done
  printf '}'
}

printf '{"schema":%s,"name":"%s","version":"%s","operation":"%s","kind":"delegated"' \
  "$SCHEMA" "$(json_escape "$NAME")" "$(json_escape "$VERSION")" "$(json_escape "$OPERATION")"

printf ',"targets":'
print_targets
printf ',"warnings":'
print_warnings
printf '}\n'

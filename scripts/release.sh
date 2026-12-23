#!/usr/bin/env bash
# Multi-module Go release helper for Pipego.
#
# Usage:
#   ./scripts/release.sh prepare v0.1.0   # Strip submodule replace directives, commit, tag all 12 modules, then restore local dev replace directives
#   ./scripts/release.sh push v0.1.0      # Push main + all 12 module tags to origin
#   ./scripts/release.sh verify v0.1.0    # Verify tagged commit has zero replace directives and builds cleanly
set -euo pipefail

ROOT_MODULE="github.com/greatacademy/pipego"

# Publishable submodules (all tagged alongside root vX.Y.Z).
# examples/ is intentionally omitted from Go module tags.
PUBLISHABLE_SUBMODULES=(
  "bus/nats"
  "bus/valkey"
  "transports/webrtc"
  "transports/whatsapp"
  "transports/livekit"
  "transports/sip"
  "client"
  "dsp"
  "text"
  "smartturn"
  "harness/pi/durable"
  "harness/pi/embed"
  "cmd/pipego"
)

ALL_MODULES=(
  "."
  "${PUBLISHABLE_SUBMODULES[@]}"
  "examples"
)

usage() {
  echo "Usage: $0 <prepare|verify|push> <vX.Y.Z>" >&2
  exit 1
}

validate_version() {
  local ver="$1"
  if [[ ! "$ver" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]]; then
    echo "error: version must match semver vX.Y.Z (got: $ver)" >&2
    exit 1
  fi
}

tags_for_version() {
  local ver="$1"
  echo "$ver"
  for mod in "${PUBLISHABLE_SUBMODULES[@]}"; do
    echo "${mod}/${ver}"
  done
}

rewrite_submodules_for_release() {
  local ver="$1"
  python3 - "$ROOT_MODULE" "$ver" "${PUBLISHABLE_SUBMODULES[@]}" <<'PY'
import pathlib, re, sys

root_mod = sys.argv[1]
ver = sys.argv[2]
submods = sys.argv[3:]

req_re = re.compile(rf'({re.escape(root_mod)}(?:/\S+)?)\s+v\S+')

for mod in submods:
    p = pathlib.Path(mod) / "go.mod"
    lines = p.read_text().splitlines()
    out = []
    in_replace_block = False
    for line in lines:
        stripped = line.strip()
        if in_replace_block:
            if stripped == ")":
                in_replace_block = False
            continue
        if stripped.startswith("replace ("):
            in_replace_block = True
            continue
        if stripped.startswith("replace ") and root_mod in stripped:
            continue
        out.append(req_re.sub(rf'\1 {ver}', line))
    # Collapse trailing blank lines to a single newline.
    while out and out[-1] == "":
        out.pop()
    p.write_text("\n".join(out) + "\n")
    print(f"Prepared {p} -> {ver} (zero replace directives)")
PY
}

restore_local_replaces() {
  local ver="$1"
  python3 - "$ROOT_MODULE" "$ver" "${PUBLISHABLE_SUBMODULES[@]}" <<'PY'
import pathlib, re, sys

root_mod = sys.argv[1]
ver = sys.argv[2]
submods = sys.argv[3:]

req_re = re.compile(rf'^\s*(?:require\s+)?({re.escape(root_mod)}(?:/\S+)?)\s+v\S+')

for mod in submods:
    p = pathlib.Path(mod) / "go.mod"
    depth = len(pathlib.Path(mod).parts)
    up = "/".join([".."] * depth)
    text = p.read_text()
    replaces = []
    for line in text.splitlines():
        m = req_re.match(line)
        if not m:
            continue
        dep = m.group(1)
        if dep == root_mod:
            target = up
        else:
            rel = dep[len(root_mod) + 1:]
            target = f"{up}/{rel}"
        if (dep, target) not in replaces:
            replaces.append((dep, target))
    if not replaces:
        continue
    lines = text.rstrip().splitlines()
    lines.append("")
    if len(replaces) == 1:
        dep, target = replaces[0]
        lines.append(f"replace {dep} => {target}")
    else:
        lines.append("replace (")
        for dep, target in replaces:
            lines.append(f"\t{dep} => {target}")
        lines.append(")")
    p.write_text("\n".join(lines) + "\n")
    print(f"Restored local replace directives in {p}")
PY
}

update_scaffold_version() {
  local ver="$1"
  python3 - "$ver" <<'PY'
import pathlib, re, sys
ver = sys.argv[1]
p = pathlib.Path("cmd/pipego/init_cmd.go")
s = p.read_text()
new_s, n = re.subn(
    r'const defaultPipegoVersion = "v[^"]+"',
    f'const defaultPipegoVersion = "{ver}"',
    s,
)
if n != 1:
    raise SystemExit(f"expected 1 defaultPipegoVersion constant in {p}, found {n}")
p.write_text(new_s)
print(f"Updated {p} defaultPipegoVersion -> {ver}")
PY
}

cmd_prepare() {
  local ver="$1"
  validate_version "$ver"

  if [[ -n "$(git status --porcelain)" ]]; then
    echo "error: working tree is not clean; commit or stash changes before releasing" >&2
    git status --short >&2
    exit 1
  fi

  if ! grep -q "^## \[${ver}\]" CHANGELOG.md; then
    echo "error: CHANGELOG.md is missing a '## [${ver}]' section" >&2
    exit 1
  fi

  for tag in $(tags_for_version "$ver"); do
    if git rev-parse -q --verify "refs/tags/${tag}" >/dev/null; then
      echo "error: tag ${tag} already exists" >&2
      exit 1
    fi
  done

  update_scaffold_version "$ver"
  rewrite_submodules_for_release "$ver"

  # Update examples/go.mod in-repo require versions too (keeping its local replace directives).
  python3 - "$ROOT_MODULE" "$ver" <<'PY'
import pathlib, re, sys
root_mod, ver = sys.argv[1], sys.argv[2]
p = pathlib.Path("examples/go.mod")
req_re = re.compile(rf'({re.escape(root_mod)}(?:/\S+)?)\s+v\S+')
p.write_text(req_re.sub(rf'\1 {ver}', p.read_text()))
PY

  echo "=== Verifying build across all ${#ALL_MODULES[@]} modules via go.work ==="
  for d in "${ALL_MODULES[@]}"; do
    (cd "$d" && CGO_ENABLED=0 go build ./...)
  done

  echo "=== Committing release state ==="
  git add -A
  git commit -m "chore(release): prepare ${ver}"

  local tag_count=$(( ${#PUBLISHABLE_SUBMODULES[@]} + 1 ))
  echo "=== Creating ${tag_count} annotated module tags for ${ver} ==="
  for tag in $(tags_for_version "$ver"); do
    git tag -a "$tag" -m "Release ${tag}"
    echo "  tagged ${tag}"
  done

  echo "=== Restoring local replace directives for ongoing development ==="
  restore_local_replaces "$ver"
  for d in "${ALL_MODULES[@]}"; do
    (cd "$d" && GOWORK=off go mod tidy)
  done
  git add -A
  git commit -m "chore(release): restore local replace directives after ${ver}"

  echo "=== Release ${ver} prepared cleanly! ==="
  echo "Run './scripts/release.sh verify ${ver}' and then './scripts/release.sh push ${ver}'."
}

cmd_verify() {
  local ver="$1"
  validate_version "$ver"

  local tag_count=$(( ${#PUBLISHABLE_SUBMODULES[@]} + 1 ))
  echo "=== Verifying all ${tag_count} tags exist and point to the same commit ==="
  local expected_sha
  expected_sha="$(git rev-list -n 1 "$ver")"
  for tag in $(tags_for_version "$ver"); do
    local sha
    sha="$(git rev-list -n 1 "$tag")"
    if [[ "$sha" != "$expected_sha" ]]; then
      echo "error: tag ${tag} points to ${sha}, expected ${expected_sha}" >&2
      exit 1
    fi
  done
  echo "All ${tag_count} tags point to ${expected_sha}"

  echo "=== Verifying zero replace directives on ${ver} across all ${tag_count} publishable go.mod files ==="
  for mod in "." "${PUBLISHABLE_SUBMODULES[@]}"; do
    local gomod="${mod}/go.mod"
    gomod="${gomod#./}"
    if git show "${ver}:${gomod}" | grep -qE '^\s*replace(\s|\()'; then
      echo "error: ${ver}:${gomod} still contains a replace directive!" >&2
      exit 1
    fi
    if git show "${ver}:${gomod}" | grep -q "${ROOT_MODULE}.*v0\.0\.0"; then
      echo "error: ${ver}:${gomod} still references v0.0.0!" >&2
      exit 1
    fi
  done
  echo "Zero replace directives and zero v0.0.0 references on ${ver}!"

  echo "=== Verifying standalone tidy-check on current main ==="
  for d in "${ALL_MODULES[@]}"; do
    (cd "$d" && GOWORK=off go mod tidy -diff)
  done
  echo "All ${#ALL_MODULES[@]} modules pass standalone tidy-check on main!"
}

cmd_push() {
  local ver="$1"
  validate_version "$ver"
  cmd_verify "$ver"

  local sub_tags=()
  for mod in "${PUBLISHABLE_SUBMODULES[@]}"; do
    sub_tags+=("${mod}/${ver}")
  done

  echo "=== Pushing main and ${#sub_tags[@]} submodule tags to origin ==="
  git push origin main "${sub_tags[@]}"

  # GitHub Actions ignores push events containing >3 tags, so push the root
  # version tag in its own single-tag push to reliably trigger release.yml.
  echo "=== Pushing root release tag ${ver} to trigger GitHub Release workflow ==="
  git push origin "${ver}"
}

[[ $# -eq 2 ]] || usage
case "$1" in
  prepare) cmd_prepare "$2" ;;
  verify)  cmd_verify "$2" ;;
  push)    cmd_push "$2" ;;
  *)       usage ;;
esac

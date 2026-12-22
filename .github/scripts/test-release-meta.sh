#!/usr/bin/env bash
# Offline self-test for release-meta.sh.
# Needs only bash and coreutils; no network, Docker, git history or repo manifests.
#
# Usage: bash .github/scripts/test-release-meta.sh
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
meta_script="${script_dir}/release-meta.sh"
work_dir="$(mktemp -d)"
trap 'rm -rf "${work_dir}"' EXIT

checks=0
failures=0

record_check() {
  checks=$((checks + 1))
}

record_failure() {
  failures=$((failures + 1))
  printf 'FAIL: %s\n' "$1" >&2
}

run_case() {
  local name="$1"
  local trigger="$2"
  local ref_name="$3"
  local backend_version="$4"
  local frontend_version="$5"
  local update_latest="$6"
  local existing_tags="$7"
  local dir="${work_dir}/${name}"

  mkdir -p "${dir}"
  set +e
  env -i \
    PATH="${PATH}" \
    TRIGGER="${trigger}" \
    REF_NAME="${ref_name}" \
    SHORT_SHA="0123456789ab" \
    UPDATE_LATEST="${update_latest}" \
    BACKEND_VERSION="${backend_version}" \
    FRONTEND_VERSION="${frontend_version}" \
    EXISTING_TAGS="${existing_tags}" \
    IMAGE_OWNER="hxjcc" \
    GITHUB_OUTPUT="${dir}/github_output" \
    bash "${meta_script}" \
    > "${dir}/stdout" 2> "${dir}/stderr"
  local status=$?
  set -e
  printf '%s\n' "${status}" > "${dir}/status"
}

assert_status() {
  local name="$1"
  local expected="$2"
  local actual
  record_check
  actual="$(cat "${work_dir}/${name}/status")"
  if [ "${actual}" != "${expected}" ]; then
    record_failure "${name}: expected exit ${expected}, got ${actual}"
  fi
}

assert_line() {
  local name="$1"
  local expected_line="$2"
  record_check
  if ! grep -Fxq -- "${expected_line}" "${work_dir}/${name}/stdout"; then
    record_failure "${name}: stdout is missing exact line '${expected_line}'"
  fi
}

assert_stdout_empty() {
  local name="$1"
  record_check
  if [ -s "${work_dir}/${name}/stdout" ]; then
    record_failure "${name}: expected empty stdout on failure"
  fi
}

assert_stderr_contains() {
  local name="$1"
  local needle="$2"
  record_check
  if ! grep -Fq -- "${needle}" "${work_dir}/${name}/stderr"; then
    record_failure "${name}: stderr is missing '${needle}'"
  fi
}

assert_github_output_matches_stdout() {
  local name="$1"
  record_check
  if ! diff -u "${work_dir}/${name}/stdout" "${work_dir}/${name}/github_output" >/dev/null 2>&1; then
    record_failure "${name}: GITHUB_OUTPUT does not match stdout"
  fi
}

assert_github_output_empty() {
  local name="$1"
  record_check
  if [ -s "${work_dir}/${name}/github_output" ]; then
    record_failure "${name}: GITHUB_OUTPUT should stay empty on failure"
  fi
}

report_case() {
  local name="$1"
  local label="$2"
  local dir="${work_dir}/${name}"
  printf '=== %s [%s] ===\n' "${label}" "${name}"
  printf 'exit: %s\n' "$(cat "${dir}/status")"
  printf 'stdout:\n'
  sed 's/^/  /' "${dir}/stdout"
  printf 'stderr:\n'
  sed 's/^/  /' "${dir}/stderr"
  printf '\n'
}

# 1. Required group: manual workflow_dispatch on a branch, default update_latest=false.
run_case "manual-branch" "branch" "feature/demo" "2.1.1" "2.1.1" "false" ""
assert_status "manual-branch" 0
assert_line "manual-branch" "release_kind=manual-sha"
assert_line "manual-branch" "version=2.1.1"
assert_line "manual-branch" "prerelease=false"
assert_line "manual-branch" "sha_tag=sha-0123456789ab"
assert_line "manual-branch" "promote_tags="
assert_line "manual-branch" "stable_aliases="
assert_line "manual-branch" "backend_image=ghcr.io/hxjcc/phdl-backend"
assert_line "manual-branch" "frontend_image=ghcr.io/hxjcc/phdl-frontend"
assert_stderr_contains "manual-branch" "publishing only sha-0123456789ab"
assert_github_output_matches_stdout "manual-branch"
report_case "manual-branch" "1. manual branch, default update_latest=false (sha-only)"

# 2. Required group: valid stable release v2.1.1.
run_case "stable-release" "tag" "v2.1.1" "2.1.1" "2.1.1" "false" "v2.0.0 v2.1.0"
assert_status "stable-release" 0
assert_line "stable-release" "release_kind=release"
assert_line "stable-release" "version=2.1.1"
assert_line "stable-release" "prerelease=false"
assert_line "stable-release" "sha_tag=sha-0123456789ab"
assert_line "stable-release" "promote_tags=v2.1.1 2.1 2 latest"
assert_line "stable-release" "stable_aliases=2.1 2 latest"
assert_github_output_matches_stdout "stable-release"
report_case "stable-release" "2. stable tag v2.1.1 (manifests 2.1.1, older tags exist)"

# 3. Required group: pre-release v2.1.1-rc.1 must not move stable aliases.
run_case "prerelease" "tag" "v2.1.1-rc.1" "2.1.1-rc.1" "2.1.1-rc.1" "false" "v2.0.0 v2.1.0"
assert_status "prerelease" 0
assert_line "prerelease" "release_kind=prerelease"
assert_line "prerelease" "version=2.1.1-rc.1"
assert_line "prerelease" "prerelease=true"
assert_line "prerelease" "promote_tags=v2.1.1-rc.1"
assert_line "prerelease" "stable_aliases="
assert_github_output_matches_stdout "prerelease"
report_case "prerelease" "3. pre-release tag v2.1.1-rc.1 (manifests 2.1.1-rc.1)"

# 4. Required group: backend/frontend versions disagree for tag v2.1.1.
run_case "manifest-mismatch" "tag" "v2.1.1" "2.1.1" "2.1.0" "false" "v2.1.0"
assert_status "manifest-mismatch" 1
assert_stdout_empty "manifest-mismatch"
assert_github_output_empty "manifest-mismatch"
assert_stderr_contains "manifest-mismatch" "version mismatch"
report_case "manifest-mismatch" "4. tag v2.1.1 with backend 2.1.1 != frontend 2.1.0"

# 5. Required group: malformed tag v2.1 is rejected.
run_case "invalid-tag" "tag" "v2.1" "2.1.1" "2.1.1" "false" "v2.1.0"
assert_status "invalid-tag" 1
assert_stdout_empty "invalid-tag"
assert_github_output_empty "invalid-tag"
assert_stderr_contains "invalid-tag" "invalid release tag"
report_case "invalid-tag" "5. malformed tag v2.1"

# 6. Extra: historical stable tag backfill only writes its exact version tag.
run_case "backfill-older-version" "tag" "v2.0.0" "2.0.0" "2.0.0" "false" "v2.1.0 v2.1.1"
assert_status "backfill-older-version" 0
assert_line "backfill-older-version" "release_kind=backfill"
assert_line "backfill-older-version" "version=2.0.0"
assert_line "backfill-older-version" "prerelease=false"
assert_line "backfill-older-version" "promote_tags=v2.0.0"
assert_line "backfill-older-version" "stable_aliases="
assert_stderr_contains "backfill-older-version" "not moving latest / X.Y / X"
assert_github_output_matches_stdout "backfill-older-version"
report_case "backfill-older-version" "6. historical stable tag v2.0.0 while v2.1.1 exists"

# 7. Extra: explicit update_latest=true on a branch promotes stable aliases.
run_case "manual-update-latest" "branch" "main" "2.1.1" "2.1.1" "true" "v2.0.0 v2.1.0"
assert_status "manual-update-latest" 0
assert_line "manual-update-latest" "release_kind=manual-promote"
assert_line "manual-update-latest" "version=2.1.1"
assert_line "manual-update-latest" "promote_tags=2.1 2 latest"
assert_line "manual-update-latest" "stable_aliases=2.1 2 latest"
assert_github_output_matches_stdout "manual-update-latest"
report_case "manual-update-latest" "7. branch with explicit update_latest=true"

# 8. Extra: explicit update_latest=true must not move aliases backwards.
run_case "manual-update-latest-refused" "branch" "main" "2.0.0" "2.0.0" "true" "v2.1.1"
assert_status "manual-update-latest-refused" 1
assert_stdout_empty "manual-update-latest-refused"
assert_github_output_empty "manual-update-latest-refused"
assert_stderr_contains "manual-update-latest-refused" "update_latest refused"
report_case "manual-update-latest-refused" "8. branch update_latest=true with older version 2.0.0"

# 9. Extra: branch manifests may differ only because nothing is promoted (warning).
run_case "manual-branch-mismatch" "branch" "feature/demo" "2.1.1" "2.1.0" "false" ""
assert_status "manual-branch-mismatch" 0
assert_line "manual-branch-mismatch" "release_kind=manual-sha"
assert_line "manual-branch-mismatch" "promote_tags="
assert_line "manual-branch-mismatch" "stable_aliases="
assert_stderr_contains "manual-branch-mismatch" "manifest versions differ"
assert_github_output_matches_stdout "manual-branch-mismatch"
report_case "manual-branch-mismatch" "9. branch with mismatched manifests, sha-only"

# 10. Extra: pre-release tag ignores update_latest=true.
run_case "prerelease-ignores-update-latest" "tag" "v2.1.1-rc.1" "2.1.1-rc.1" "2.1.1-rc.1" "true" "v2.1.0"
assert_status "prerelease-ignores-update-latest" 0
assert_line "prerelease-ignores-update-latest" "release_kind=prerelease"
assert_line "prerelease-ignores-update-latest" "prerelease=true"
assert_line "prerelease-ignores-update-latest" "promote_tags=v2.1.1-rc.1"
assert_line "prerelease-ignores-update-latest" "stable_aliases="
assert_stderr_contains "prerelease-ignores-update-latest" "UPDATE_LATEST is ignored"
assert_github_output_matches_stdout "prerelease-ignores-update-latest"
report_case "prerelease-ignores-update-latest" "10. pre-release tag with update_latest=true"

if [ "${failures}" -ne 0 ]; then
  printf 'RESULT: %d of %d checks failed across 10 scenarios\n' "${failures}" "${checks}" >&2
  exit 1
fi
printf 'RESULT: all %d checks passed across 10 scenarios\n' "${checks}"

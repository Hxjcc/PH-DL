#!/usr/bin/env bash
# Resolve PH-DL release tags deterministically from the Git ref and the two
# version manifests. The script is dependency-light on purpose so the exact
# same logic runs in GitHub Actions and in offline tests
# (see .github/scripts/test-release-meta.sh).
#
# Inputs (environment variables):
#   TRIGGER              "tag" or "branch" (default: GITHUB_REF_TYPE, else branch)
#   REF_NAME             tag or branch name (default: GITHUB_REF_NAME)
#   SHORT_SHA            12-char commit id (default: first 12 chars of GITHUB_SHA)
#   UPDATE_LATEST        "true"/"false"; only honoured for branch runs (default false)
#   BACKEND_VERSION      override backend/Cargo.toml version (used by offline tests)
#   FRONTEND_VERSION     override frontend/package.json version (used by offline tests)
#   EXISTING_TAGS        existing v* tags, whitespace separated. When unset the
#                        script runs `git tag --list 'v*'` for downgrade protection.
#   IMAGE_OWNER          GHCR owner (default: GITHUB_REPOSITORY_OWNER, else hxjcc)
#   GITHUB_OUTPUT        when set, resolved key=value lines are appended
#   GITHUB_STEP_SUMMARY  when set, a Markdown resolution table is appended
#
# Outputs (key=value, always printed to stdout and optionally to GITHUB_OUTPUT):
#   release_kind    release | prerelease | backfill | manual-promote | manual-sha
#   version         version used for OCI labels
#   prerelease      true | false
#   sha_tag         sha-<12 hex>
#   promote_tags    tags to stamp after the compose smoke passed; may be empty
#   stable_aliases  tags among promote_tags that move the stable aliases; may be empty
#   backend_image   ghcr.io/<owner>/phdl-backend
#   frontend_image  ghcr.io/<owner>/phdl-frontend
#
# Exit status: 0 when the ref may be built/published, 1 with an error on stderr.
#
# Policy summary:
#   * vX.Y.Z tag: manifests must both equal X.Y.Z. If no stable tag newer than
#     X.Y.Z exists, promote vX.Y.Z + X.Y + X + latest; otherwise only vX.Y.Z.
#   * vX.Y.Z-<pre> tag: manifests must both equal X.Y.Z-<pre>; only that tag is
#     promoted. latest / X.Y / X are never touched by a pre-release.
#   * workflow_dispatch on a branch: only sha-<12> by default. With
#     update_latest=true (stable, matching manifests) X.Y + X + latest are moved.
#     That explicit promotion is still refused when a newer stable tag exists.
#
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "${script_dir}/../.." && pwd)"

fail() {
  printf 'ERROR: %s\n' "$*" >&2
  exit 1
}

note() {
  printf 'NOTE: %s\n' "$*" >&2
}

read_backend_version() {
  local file="${repo_root}/backend/Cargo.toml"
  [ -f "${file}" ] || fail "backend/Cargo.toml not found at ${file}"
  # Print the first [package] `version = "..."` line and quit (no pipe, so no SIGPIPE/pipefail risk).
  sed -n '/^version = "/ { s/^version = "\([^"]*\)".*/\1/; p; q; }' "${file}"
}

read_frontend_version() {
  local file="${repo_root}/frontend/package.json"
  [ -f "${file}" ] || fail "frontend/package.json not found at ${file}"
  sed -n '/^[[:space:]]*"version":[[:space:]]*"/ { s/^[[:space:]]*"version":[[:space:]]*"\([^"]*\)".*/\1/; p; q; }' "${file}"
}

if [ -z "${BACKEND_VERSION+x}" ]; then
  backend_version="$(read_backend_version)"
else
  backend_version="${BACKEND_VERSION}"
fi
if [ -z "${FRONTEND_VERSION+x}" ]; then
  frontend_version="$(read_frontend_version)"
else
  frontend_version="${FRONTEND_VERSION}"
fi

trigger="${TRIGGER:-${GITHUB_REF_TYPE:-branch}}"
ref_name="${REF_NAME:-${GITHUB_REF_NAME:-}}"

if [ -n "${SHORT_SHA:-}" ]; then
  short_sha="${SHORT_SHA}"
elif [ -n "${GITHUB_SHA:-}" ]; then
  short_sha="${GITHUB_SHA:0:12}"
else
  fail "SHORT_SHA or GITHUB_SHA must be set"
fi
[[ "${short_sha}" =~ ^[0-9a-fA-F]{12}$ ]] \
  || fail "SHORT_SHA must be exactly 12 hexadecimal characters, got '${short_sha}'"
short_sha="$(printf '%s' "${short_sha}" | tr '[:upper:]' '[:lower:]')"

update_latest_raw="${UPDATE_LATEST:-false}"
update_latest="$(printf '%s' "${update_latest_raw}" | tr '[:upper:]' '[:lower:]')"
case "${update_latest}" in
  true | 1 | yes | on) update_latest=true ;;
  false | 0 | no | off | '') update_latest=false ;;
  *) fail "UPDATE_LATEST must be a boolean (true/false), got '${update_latest_raw}'" ;;
esac

owner="${IMAGE_OWNER:-${GITHUB_REPOSITORY_OWNER:-hxjcc}}"
owner="$(printf '%s' "${owner}" | tr '[:upper:]' '[:lower:]')"
[ -n "${owner}" ] || fail "IMAGE_OWNER resolved to an empty string"
backend_image="ghcr.io/${owner}/phdl-backend"
frontend_image="ghcr.io/${owner}/phdl-frontend"

# Existing release tags are needed to stop a backfill of an older stable
# version from moving latest / X.Y / X backwards. Tests pass EXISTING_TAGS
# explicitly; in Actions the meta job checks out full history and we can ask git.
if [ -n "${EXISTING_TAGS+x}" ]; then
  existing_tags="${EXISTING_TAGS}"
elif command -v git >/dev/null 2>&1 \
  && git -C "${repo_root}" rev-parse --git-dir >/dev/null 2>&1; then
  existing_tags="$(git -C "${repo_root}" tag --list 'v*' 2>/dev/null || true)"
else
  existing_tags=""
  note "existing git tags are unavailable; downgrade/backfill protection is disabled"
fi

stable_re='^[0-9]+\.[0-9]+\.[0-9]+$'
prerelease_re='^[0-9]+\.[0-9]+\.[0-9]+-[0-9A-Za-z.-]+$'

version_gt() {
  local a_major a_minor a_patch b_major b_minor b_patch
  IFS='.' read -r a_major a_minor a_patch <<< "$1"
  IFS='.' read -r b_major b_minor b_patch <<< "$2"
  if ((10#${a_major} != 10#${b_major})); then
    ((10#${a_major} > 10#${b_major}))
    return
  fi
  if ((10#${a_minor} != 10#${b_minor})); then
    ((10#${a_minor} > 10#${b_minor}))
    return
  fi
  ((10#${a_patch} > 10#${b_patch}))
}

has_newer_stable_release() {
  local wanted="$1"
  local token candidate
  # shellcheck disable=SC2086 # deliberate word splitting on whitespace
  for token in ${existing_tags}; do
    candidate="${token#v}"
    [[ "${candidate}" =~ ${stable_re} ]] || continue
    if version_gt "${candidate}" "${wanted}"; then
      return 0
    fi
  done
  return 1
}

major_minor_of() {
  local version="$1"
  local major="${version%%.*}"
  local rest="${version#*.}"
  local minor="${rest%%.*}"
  printf '%s.%s' "${major}" "${minor}"
}

release_kind=""
version=""
prerelease="false"
promote_tags=""
stable_aliases=""
major_minor=""

case "${trigger}" in
  tag)
    [ -n "${ref_name}" ] || fail "REF_NAME is required for tag-triggered runs"
    case "${ref_name}" in
      v*) ;;
      *) fail "invalid release tag '${ref_name}': expected a tag starting with 'v' (for example v2.1.1)" ;;
    esac
    tag_version="${ref_name#v}"
    if [[ "${tag_version}" =~ ${stable_re} ]]; then
      tag_kind="stable"
    elif [[ "${tag_version}" =~ ${prerelease_re} ]]; then
      tag_kind="prerelease"
    else
      fail "invalid release tag '${ref_name}': expected vMAJOR.MINOR.PATCH or vMAJOR.MINOR.PATCH-<prerelease>"
    fi

    if [ "${update_latest}" = "true" ]; then
      note "UPDATE_LATEST is ignored for tag-triggered runs; the tag alone decides alias promotion"
    fi

    [ -n "${backend_version}" ] || fail "could not read version from backend/Cargo.toml"
    [ -n "${frontend_version}" ] || fail "could not read version from frontend/package.json"
    [ "${backend_version}" = "${frontend_version}" ] \
      || fail "version mismatch: backend/Cargo.toml is '${backend_version}' but frontend/package.json is '${frontend_version}'"
    [ "${backend_version}" = "${tag_version}" ] \
      || fail "tag '${ref_name}' does not match manifest versions: backend/frontend report '${backend_version}', expected '${tag_version}'"

    version="${tag_version}"
    if [ "${tag_kind}" = "prerelease" ]; then
      release_kind="prerelease"
      prerelease="true"
      promote_tags="v${version}"
      # Intentionally never touch latest / X.Y / X for pre-releases.
    elif has_newer_stable_release "${version}"; then
      release_kind="backfill"
      prerelease="false"
      promote_tags="v${version}"
      note "stable version ${version} is older than an existing stable release tag; not moving latest / X.Y / X"
    else
      release_kind="release"
      prerelease="false"
      major_minor="$(major_minor_of "${version}")"
      stable_aliases="${major_minor} ${major_minor%%.*} latest"
      promote_tags="v${version} ${stable_aliases}"
    fi
    ;;

  branch)
    [ -n "${backend_version}" ] || fail "could not read version from backend/Cargo.toml"
    [ -n "${frontend_version}" ] || fail "could not read version from frontend/package.json"
    version="${backend_version}"

    if [ "${update_latest}" = "true" ]; then
      [ "${backend_version}" = "${frontend_version}" ] \
        || fail "update_latest requires matching manifest versions, but backend/Cargo.toml is '${backend_version}' and frontend/package.json is '${frontend_version}'"
      [[ "${backend_version}" =~ ${stable_re} ]] \
        || fail "update_latest requires a stable manifest version (MAJOR.MINOR.PATCH), got '${backend_version}'"
      if has_newer_stable_release "${version}"; then
        fail "update_latest refused: manifest version '${version}' is older than an existing stable release tag; publish from a tag or bump the version"
      fi
      release_kind="manual-promote"
      prerelease="false"
      major_minor="$(major_minor_of "${version}")"
      stable_aliases="${major_minor} ${major_minor%%.*} latest"
      promote_tags="${stable_aliases}"
    else
      release_kind="manual-sha"
      prerelease="false"
      if [ "${backend_version}" != "${frontend_version}" ]; then
        note "manifest versions differ (backend '${backend_version}', frontend '${frontend_version}'); continuing because only sha-${short_sha} is published and nothing is promoted"
      fi
      note "branch build with update_latest=false: publishing only sha-${short_sha}; stable aliases are not updated"
    fi
    ;;

  *)
    fail "unsupported TRIGGER '${trigger}' (expected 'tag' or 'branch')"
    ;;
esac

write_summary() {
  [ -n "${GITHUB_STEP_SUMMARY:-}" ] || return 0
  {
    echo "## Release resolution"
    echo ""
    echo "| Field | Value |"
    echo "| --- | --- |"
    echo "| Trigger | \`${trigger}\` (\`${ref_name:-n/a}\`) |"
    echo "| Release kind | \`${release_kind}\` |"
    echo "| Version | \`${version}\` |"
    echo "| Prerelease | \`${prerelease}\` |"
    echo "| Immutable tag | \`sha-${short_sha}\` |"
    if [ -n "${promote_tags}" ]; then
      echo "| Tags to promote after smoke | \`${promote_tags}\` |"
    else
      echo "| Tags to promote after smoke | none (sha-only) |"
    fi
    if [ -n "${stable_aliases}" ]; then
      echo "| Stable aliases | \`${stable_aliases}\` |"
    else
      echo "| Stable aliases | none |"
    fi
  } >> "${GITHUB_STEP_SUMMARY}"
}

emit() {
  local key="$1"
  local value="$2"
  printf '%s=%s\n' "${key}" "${value}"
  if [ -n "${GITHUB_OUTPUT:-}" ]; then
    printf '%s=%s\n' "${key}" "${value}" >> "${GITHUB_OUTPUT}"
  fi
}

write_summary

emit release_kind "${release_kind}"
emit version "${version}"
emit prerelease "${prerelease}"
emit sha_tag "sha-${short_sha}"
emit promote_tags "${promote_tags}"
emit stable_aliases "${stable_aliases}"
emit backend_image "${backend_image}"
emit frontend_image "${frontend_image}"

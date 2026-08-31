#!/usr/bin/env bash
set -euo pipefail

repo_root="$(git rev-parse --show-toplevel)"
release_tag="$(git describe --tags --abbrev=0 HEAD)"
work_root="$(mktemp -d)"
release_root="${work_root}/release"
store_root="${work_root}/fixture"
compat_java_opts="${JAVA_OPTS:-} --enable-native-access=ALL-UNNAMED"

cleanup() {
  rm -rf "${work_root}"
}
trap cleanup EXIT

echo "Writing compatibility fixture with konserve-lmdb ${release_tag}"
git clone --quiet --depth 1 --branch "${release_tag}" \
  https://github.com/replikativ/konserve-lmdb.git "${release_root}"

fixture_path="${repo_root}/test/backward_compatibility_test/src"
old_deps="{:deps {org.replikativ/konserve-lmdb {:local/root \"${release_root}\"}} :paths [\"${fixture_path}\"]}"
current_deps="{:deps {org.replikativ/konserve-lmdb {:local/root \"${repo_root}\"}} :paths [\"${fixture_path}\"]}"

BACK_COMPAT_ROOT="${store_root}" JAVA_OPTS="${compat_java_opts}" \
  clojure -Sdeps "${old_deps}" -X backward-test/write
echo "Reading, mutating, and reopening ${release_tag} fixture with $(git rev-parse --short HEAD)"
BACK_COMPAT_ROOT="${store_root}" JAVA_OPTS="${compat_java_opts}" \
  clojure -Sdeps "${current_deps}" -X backward-test/verify

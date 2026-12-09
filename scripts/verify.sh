#!/usr/bin/env bash
set -uo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root" || exit 1

ACTIONLINT_IMAGE=rhysd/actionlint:1.7.12@sha256:b1934ee5f1c509618f2508e6eb47ee0d3520686341fec936f3b79331f9315667
GITLEAKS_IMAGE=ghcr.io/gitleaks/gitleaks:v8.30.1@sha256:c00b6bd0aeb3071cbcb79009cb16a60dd9e0a7c60e2be9ab65d25e6bc8abbb7f
RUST_IMAGE=rust:1.100.0-bookworm@sha256:75d26c23c24cc6ea1cdabf0714a6bff8fd7bf3248716043fd7ae86dac7f41b94
CARGO_DENY_VERSION=0.22.2
CARGO_DENY_SHA256_AARCH64=e35a08517fd126a360361b316af76fbbbb55e608ce765010a9b5a537851b80fd
CARGO_DENY_SHA256_X86_64=9f831cfb5d03a5093c0810091a7bd3b5e4724a1288cbe5718d8ce8cef2590adf
FEATURE_SETS=("" outbox inbox deadline saga events projection)
ALL_STEPS=(fmt clippy test doctest doc deny english actionlint gitleaks msrv)

pull_image() {
  local image=$1 attempt
  docker image inspect "$image" >/dev/null 2>&1 && return 0
  for attempt in 1 2 3; do
    docker pull --quiet "$image" >/dev/null 2>&1 && return 0
    sleep $((attempt * 10))
  done
  docker pull --quiet "$image" >/dev/null
}

docker_host() {
  [ -n "${DOCKER_HOST:-}" ] || DOCKER_HOST=$(docker context inspect --format '{{.Endpoints.docker.Host}}' 2>/dev/null) || true
  [ -z "${DOCKER_HOST:-}" ] || export DOCKER_HOST
}

step_fmt() {
  cargo fmt --all --check
}

step_clippy() {
  local features
  cargo clippy --locked --workspace --all-targets --all-features -- -D warnings || return
  for features in "${FEATURE_SETS[@]}"; do
    echo "clippy: outlast with features [${features}]"
    cargo clippy --locked -p outlast --lib --no-default-features ${features:+--features "$features"} -- -D warnings || return
  done
}

step_test() {
  docker_host
  cargo test --locked --workspace --all-features --all-targets
}

step_doctest() {
  cargo test --locked --workspace --all-features --doc
}

step_doc() {
  RUSTDOCFLAGS="-D warnings" cargo doc --locked --workspace --all-features --no-deps
}

step_deny() {
  local arch sha256 cache archive name
  pull_image "$RUST_IMAGE" || return
  arch=$(docker run --rm "$RUST_IMAGE" uname -m) || return
  case $arch in
    aarch64) sha256=$CARGO_DENY_SHA256_AARCH64 ;;
    x86_64) sha256=$CARGO_DENY_SHA256_X86_64 ;;
    *) echo "verify: no cargo-deny archive is pinned for $arch" >&2; return 1 ;;
  esac
  cache=${INSTALL_CACHE:-$root/build/install}
  name=cargo-deny-$CARGO_DENY_VERSION-$arch-unknown-linux-musl
  archive=$cache/$name.tar.gz
  mkdir -p "$cache/cargo-deny-home" || return
  if [ ! -f "$archive" ]; then
    curl -fsSL --retry 3 --retry-all-errors -o "$archive.part" \
      "https://github.com/EmbarkStudios/cargo-deny/releases/download/$CARGO_DENY_VERSION/$name.tar.gz" && mv "$archive.part" "$archive" || return
  fi
  echo "$sha256  $archive" | shasum -a 256 -c --quiet - ||
    { echo "cargo-deny: the archive of $CARGO_DENY_VERSION for $arch does not match its pinned SHA-256" >&2; return 1; }
  docker run --rm --user "$(id -u):$(id -g)" -e HOME=/tmp -e CARGO_HOME=/cargo-home \
    -v "$archive:/cargo-deny.tar.gz:ro" -v "$cache/cargo-deny-home:/cargo-home" -v "$root:/repo:ro" -w /repo "$RUST_IMAGE" \
    sh -c 'tar -xzf /cargo-deny.tar.gz -C /tmp --strip-components 1 && /tmp/cargo-deny --locked check'
}

step_english() {
  git ls-files -z | xargs -0 perl -ne '
    BEGIN { $found = 0 }
    if (-T $ARGV && /[^\x00-\x7F]/) { print "$ARGV:$.: non-ASCII character\n"; $found = 1 }
    close ARGV if eof;
    END { exit $found }'
}

step_actionlint() {
  local workflows=(.github/workflows/*.yml)
  pull_image "$ACTIONLINT_IMAGE" || return
  docker run --rm -v "$root:/repo" -w /repo "$ACTIONLINT_IMAGE" -color "${workflows[@]}"
}

step_gitleaks() {
  local git_dir output status
  git_dir=$(git rev-parse --path-format=absolute --git-common-dir) || return
  pull_image "$GITLEAKS_IMAGE" || return
  output=$(docker run --rm --user "$(id -u):$(id -g)" -v "$root:/repo" -v "$git_dir:$git_dir:ro" \
    -e GIT_CONFIG_COUNT=1 -e GIT_CONFIG_KEY_0=safe.directory -e GIT_CONFIG_VALUE_0='*' \
    "$GITLEAKS_IMAGE" git /repo --redact --verbose --no-color 2>&1)
  status=$?
  echo "$output"
  [ "$status" -eq 0 ] || return "$status"
  if echo "$output" | grep -q ' 0 commits scanned'; then
    echo "gitleaks: no commit was scanned" >&2
    return 1
  fi
}

step_msrv() {
  local msrv
  msrv=$(sed -n 's/^rust-version = "\(.*\)"$/\1/p' Cargo.toml)
  [ -n "$msrv" ] || { echo "verify: Cargo.toml names no rust-version" >&2; return 1; }
  rustup toolchain install "$msrv" --profile minimal --no-self-update &&
    cargo "+$msrv" check --locked --workspace --all-features
}

steps=("$@")
[ ${#steps[@]} -gt 0 ] || steps=("${ALL_STEPS[@]}")
for step in "${steps[@]}"; do
  declare -F "step_$step" >/dev/null || { echo "unknown step: $step (known: ${ALL_STEPS[*]})" >&2; exit 2; }
done

failed=()
for step in "${steps[@]}"; do
  echo "==> $step"
  if "step_$step"; then
    echo "<== $step ok"
  else
    echo "<== $step FAILED"
    failed+=("$step")
  fi
done

if [ ${#failed[@]} -gt 0 ]; then
  echo "FAILED: ${failed[*]}"
  exit 1
fi
echo "PASSED: ${steps[*]}"

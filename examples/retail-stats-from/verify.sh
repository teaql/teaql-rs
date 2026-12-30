#!/usr/bin/env bash
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
scratch="$(mktemp -d "${TMPDIR:-/tmp}/teaql-retail-stats.XXXXXXXX")"
cleanup() {
  result=$?
  trap - EXIT
  rm -rf -- "$scratch" || true
  exit "$result"
}
trap cleanup EXIT
export TEAQL_LOG_ENDPOINT="$scratch/teaql.log"
if [[ -z "${CARGO_TARGET_DIR:-}" ]]; then
  export CARGO_TARGET_DIR="$scratch/target"
  export CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0
fi
fingerprint() {
  (cd "$here" && find model.xml Cargo.lock rust-lib-core -type f -exec shasum -a 256 {} + | LC_ALL=C sort)
}
fingerprint > "$scratch/inputs"
for round in 1 2; do
  if ! cargo run --offline --locked --manifest-path "$here/rust-app-console/Cargo.toml" \
      > "$scratch/output-$round" 2> "$scratch/build.log"; then
    tail -60 "$scratch/build.log" >&2
    exit 1
  fi
  grep -q '^PASS Case 008:' "$scratch/output-$round"
done
cmp "$scratch/output-1" "$scratch/output-2"
fingerprint > "$scratch/after"
cmp "$scratch/inputs" "$scratch/after"
cat "$scratch/output-1"

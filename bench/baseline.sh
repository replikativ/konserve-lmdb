#!/usr/bin/env bash
#
# One command that captures every number we compare boring changes against.
#
# It exists because comparing across ad-hoc runs is how this project has
# repeatedly fooled itself: a benchmark typed by hand in one session and
# remembered in the next is not a measurement, it is a recollection. This
# writes a stamped file, and the only honest comparison is a diff between two
# of them produced by this script.
#
# Usage:
#   bench/baseline.sh                 # -> bench/results/<sha>-<stamp>.txt
#   bench/baseline.sh before-refactor # -> bench/results/before-refactor.txt
#
# The boring under test is whatever :boring-local resolves to (../boring), so
# the recorded boring SHA below is the one that matters, not this repo's.
set -uo pipefail
cd "$(dirname "$0")/.."

LABEL="${1:-}"
BORING_SHA=$(git -C ../boring rev-parse --short HEAD 2>/dev/null || echo unknown)
BORING_DIRTY=$(git -C ../boring status --porcelain 2>/dev/null | head -1)
SELF_SHA=$(git rev-parse --short HEAD 2>/dev/null || echo unknown)
STAMP=$(date -u +%Y%m%dT%H%M%SZ)
OUT="bench/results/${LABEL:-${BORING_SHA}-${STAMP}}.txt"
mkdir -p bench/results

{
  echo "konserve-lmdb benchmark baseline"
  echo "  captured    $STAMP"
  echo "  konserve-lmdb $SELF_SHA"
  echo "  boring        $BORING_SHA${BORING_DIRTY:+  (WORKING TREE DIRTY -- not a reproducible point)}"
  echo "  jvm           $(java -version 2>&1 | head -1)"
  echo "  loadavg       $(cut -d' ' -f1-3 /proc/loadavg 2>/dev/null || echo n/a)"
  echo "  cpus          $(nproc 2>/dev/null || echo n/a)"
  echo
  echo "=============================================================="
  echo "store benchmark (put/get/batch vs native FFI and datalevin)"
  echo "=============================================================="
  timeout 2400 clojure -M:boring-local:bench 2000 2>&1
  echo
  echo "=============================================================="
  echo "projection profile (boring.nav vs decode-then-get-in)"
  echo "=============================================================="
  timeout 2400 clojure -M:boring-local:bench-projection 2>&1
} | tee "$OUT"

echo
echo "wrote $OUT"
if [ -n "$BORING_DIRTY" ]; then
  echo "WARNING: ../boring has uncommitted changes; this baseline is not reproducible."
fi

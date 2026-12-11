#!/usr/bin/env bash
# PhysioNet/CinC Challenge 2012 (open access, ODC-By 1.0): 12,000 ICU stays of charted vital signs.
# Silva et al., Computing in Cardiology 2012. Fetched from PhysioNet's AWS Open Data mirror;
# never committed (data/ is git-ignored).
set -euo pipefail
BASE=https://physionet-open.s3.amazonaws.com/challenge-2012/1.0.0
OUT=${1:-data/raw}
mkdir -p "$OUT"
for s in a b c; do
  [ -d "$OUT/set-$s" ] || { curl -sf --retry 5 "$BASE/set-$s.tar.gz" | tar -xz -C "$OUT"; }
done
echo "$(find "$OUT" -name '*.txt' | wc -l) stay files in $OUT"

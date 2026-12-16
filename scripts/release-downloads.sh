#!/usr/bin/env bash
# Usage: release-downloads.sh [owner/repo] (default nuthatch-org/nuthatch)
# NUTHATCH_DOWNLOADS_DIR defaults to ${XDG_STATE_HOME:-$HOME/.local/state}/nuthatch-downloads.
# NUTHATCH_INTERNAL_LEDGER defaults to internal.tsv in that directory.
set -euo pipefail

repo=${1:-nuthatch-org/nuthatch}
dir=${NUTHATCH_DOWNLOADS_DIR:-${XDG_STATE_HOME:-$HOME/.local/state}/nuthatch-downloads}
ledger=${NUTHATCH_INTERNAL_LEDGER:-$dir/internal.tsv}
mkdir -p "$dir"
read -r now today <<<"$(date -u '+%s %F')"

total=$(gh api --paginate "repos/$repo/releases?per_page=100" \
  --jq '.[].assets[] | select(.name | test("^nuthatch-.*\\.tar\\.gz$")) | .download_count' |
  awk '{s += $1} END {printf "%.0f\n", s}')

state=$dir/last-total
snapshot=$(mktemp "$dir/.snapshot.XXXXXX")
trap 'rm -f "$snapshot"' EXIT
printf '%s\t%s\t%s\n' "$now" "$total" "$repo" >"$snapshot"

prev_time= prev= prev_repo=
if [ -f "$state" ]; then
  IFS=$'\t' read -r prev_time prev prev_repo <"$state"
fi
# A legacy total-only snapshot has no usable start time.
if [ -z "$prev_repo" ]; then
  mv "$snapshot" "$state"
  echo "first timestamped snapshot: total=$total" >&2
  exit 0
fi
if [ "$prev_repo" != "$repo" ] || [ "$now" -le "$prev_time" ]; then
  echo "release-downloads: use a separate state directory per repository and increasing snapshot times" >&2
  exit 1
fi

delta=$((total - prev))
ours=0
if [ -f "$ledger" ]; then
  ours=$(awk -F '\t' -v start="$prev_time" -v end="$now" -v repo="$repo" '
    $1 ~ /^[0-9]+$/ && $1 >= start && $1 < end &&
    $4 ~ /^nuthatch-.*\.tar\.gz$/ && $5 == repo { count++ }
    END { print count + 0 }
  ' "$ledger")
fi
others=$((delta - ours))
mark=
if [ "$others" -lt 0 ]; then others=0 mark='*'; fi

[ -f "$dir/report.tsv" ] || printf 'date\ttotal_delta\tours\tothers\n' >"$dir/report.tsv"
printf '%s\t%s\t%s\t%s%s\n' "$today" "$delta" "$ours" "$others" "$mark" >>"$dir/report.tsv"
mv "$snapshot" "$state"
echo "release-downloads: others includes untracked internal downloads, including CI" >&2
tail -1 "$dir/report.tsv"

#!/usr/bin/env bash
# Usage: release-fetch.sh <role> <tag> [gh release download args...]
# Set NUTHATCH_INTERNAL_LEDGER to opt in to a local ledger of successful fetches.
# Rows contain UTC epoch seconds, role, tag, asset name, and owner/repo.
set -euo pipefail

if [ $# -lt 2 ]; then
  echo "usage: $0 <role> <tag> [gh release download args...]" >&2
  exit 2
fi
role=$1 tag=$2
shift 2

ledger=${NUTHATCH_INTERNAL_LEDGER:-}
if [ -z "$ledger" ]; then
  gh release download "$tag" "$@"
  echo "release-fetch: role=$role tag=$tag ledger=disabled" >&2
  exit 0
fi

# Resolve the patterns against the same release and repository used by the download.
# A single asset matching multiple patterns contributes only one ledger row.
args=("$@")
patterns=() repo_args=()
dir=. output= archive= skip_existing=
for ((i = 0; i < ${#args[@]}; i++)); do
  arg=${args[i]}
  case $arg in
    -p|--pattern|-R|--repo|-D|--dir|-O|--output|-A|--archive)
      i=$((i + 1))
      value=${args[i]:-}
      ;;
    --*=*) value=${arg#*=}; arg=${arg%%=*} ;;
    -[pRDOA]?*) value=${arg:2}; arg=${arg:0:2} ;;
    *) value= ;;
  esac
  case $arg in
    -p|--pattern) patterns+=("$value") ;;
    -R|--repo) repo_args=(--repo "$value") ;;
    -D|--dir) dir=$value ;;
    -O|--output) output=$value ;;
    -A|--archive) archive=$value ;;
    --skip-existing) skip_existing=1 ;;
    --help|-h) exec gh release download "$tag" "$@" ;;
  esac
done

matched=()
if [ ${#patterns[@]} -gt 0 ] || [ -z "$archive" ]; then
  inventory=$(gh release view "$tag" ${repo_args[@]+"${repo_args[@]}"} --json url,assets \
    --jq '(.url | split("/") | .[3:5] | join("/")), .assets[].name')
  {
    IFS= read -r repo
    while IFS= read -r asset; do
      dest=$dir/${output:-$asset}
      if [ -n "$skip_existing" ] && [ "$output" != - ] && [ -e "$dest" ]; then
        continue
      fi
      if [ ${#patterns[@]} -eq 0 ]; then
        matched+=("$asset")
      else
        for pattern in "${patterns[@]}"; do
          if [[ $asset == $pattern ]]; then
            matched+=("$asset")
            break
          fi
        done
      fi
    done
  } <<<"$inventory"
fi

gh release download "$tag" "$@"
echo "release-fetch: role=$role tag=$tag assets=${#matched[@]}" >&2
if [ ${#matched[@]} -gt 0 ]; then
  mkdir -p "$(dirname "$ledger")"
  timestamp=$(date -u +%s)
  for asset in "${matched[@]}"; do
    printf '%s\t%s\t%s\t%s\t%s\n' "$timestamp" "$role" "$tag" "$asset" "$repo"
  done >>"$ledger"
fi

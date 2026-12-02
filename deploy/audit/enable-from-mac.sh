#!/usr/bin/env bash
# Turns on the sealed-history audit (#1786) on Helsinki's four tip-following units, run from a
# workstation that can `ssh root@<host>`:
#   AUDIT_RPC=<url> [AUDIT_SPAN=<blocks>] deploy/audit/enable-from-mac.sh [root@89.167.109.4]
#
# The URL may carry a key, so it travels on ssh's stdin and lands in a 0600 EnvironmentFile as
# NUTHATCH_AUDIT_RPC, never in an argument or a unit file (#3221). A unit an earlier run gave
# `--audit-rpc` has the argument removed. Re-run to rotate the URL.
# The audit refuses an endpoint the nest indexes from or sealed its history from: its unit's --rpc
# and --rpc-fallback, and its nuthatch.toml rpc_urls. Every unit is checked before any is edited.
# A unit that does not come back ready and audited has its files restored and is restarted.
set -euo pipefail
host=${1:-root@89.167.109.4}
audit=${AUDIT_RPC:?set AUDIT_RPC to an endpoint none of the nests index from}
span=${AUDIT_SPAN:-}
[[ $audit =~ ^https?://[^[:space:]\"\'\\]+$ ]] || { echo "AUDIT_RPC must be an http(s) URL without spaces, quotes or backslashes" >&2; exit 2; }
[[ $span =~ ^[0-9]*$ ]] || { echo "AUDIT_SPAN must be a number of blocks" >&2; exit 2; }
{
  printf 'AUDIT=%q\nSPAN=%q\n' "$audit" "$span"
  cat <<'BOX'
# Braced and fed /dev/null, so no command in it can read the rest of this script off stdin.
{
set -euo pipefail
UNIT_DIR=/etc/systemd/system
ENV_DIR=/etc/nuthatch
units=(graph-allocations-nest-next graph-gns-nest-next nuthatch-dips data-services-nest)
ah=$(printf '%s' "$AUDIT" | sed -E 's|^[a-z]+://||; s|[/?#].*||; s|.*@||; s|:[0-9]*$||')
die() { echo "STOP: $*" >&2; exit 1; }

strip_flag() {
  local l=$1 re="^(.*)[[:space:]]$2(=|[[:space:]]+)[^[:space:]]+(.*)$"
  while [[ $l =~ $re ]]; do l=${BASH_REMATCH[1]}${BASH_REMATCH[3]}; done
  printf '%s' "$l"
}
# File $1 without the old argument; $2=1 for the file whose ExecStart runs, which takes the span.
rewrite() {
  local l
  while IFS= read -r l || [ -n "$l" ]; do
    case $l in ExecStart=/*)
      l=$(strip_flag "$l" --audit-rpc)
      if [ -n "$SPAN" ]; then
        l=$(strip_flag "$l" --audit-span)
        [ "$2" != 1 ] || l="$l --audit-span $SPAN"
      fi ;;
    esac
    printf '%s\n' "$l"
  done <"$1"
}
has_argument() { grep -v '^[[:space:]]*[#;]' "$1" | grep -q -- '--audit-rpc'; }

todo=() files=() ports=()
for u in "${units[@]}"; do
  f=""
  for c in "$UNIT_DIR/$u.service" "$UNIT_DIR/$u.service.d"/*.conf; do
    [ -f "$c" ] && grep -qE "^ExecStart=/" "$c" && f=$c
  done
  [ -n "$f" ] || die "$u: no file sets its ExecStart; nothing was changed"
  line=$(grep -E "^ExecStart=/" "$f" | tail -n 1)
  [[ $line != *\\ ]] || die "$u: the ExecStart in $f continues onto the next line; edit it by hand. Nothing was changed"
  bin=$(printf '%s' "$line" | grep -oE "^ExecStart=/[^ ]+" | sed "s/^ExecStart=//")
  dir=$(printf '%s' "$line" | grep -oE -- "--dir [^ ]+" | cut -d' ' -f2)
  "$bin" dev --help | grep NUTHATCH_AUDIT_RPC >/dev/null \
    || die "$u runs $bin, which does not read NUTHATCH_AUDIT_RPC; roll a release that does first. Nothing was changed"
  if [[ $(strip_flag "$line" --audit-rpc) == *"$ah"* ]] || grep -qF "$ah" "$dir/nuthatch.toml"; then
    die "$u indexes or sealed from $ah (its unit or $dir/nuthatch.toml); nothing was changed"
  fi
  old=0
  for c in "$UNIT_DIR/$u.service" "$UNIT_DIR/$u.service.d"/*.conf; do
    [ -f "$c" ] && has_argument "$c" || continue
    old=1
    ! rewrite "$c" 0 | grep -v '^[[:space:]]*[#;]' | grep -q -- '--audit-rpc' \
      || die "$u: cannot remove --audit-rpc from $c; edit it by hand. Nothing was changed"
  done
  if [ $old = 0 ] && [ -f "$UNIT_DIR/$u.service.d/50-audit.conf" ] \
    && [ "$(cat "$ENV_DIR/audit-$u.env" 2>/dev/null)" = "NUTHATCH_AUDIT_RPC=$AUDIT" ] \
    && { [ -z "$SPAN" ] || [[ "$line " == *" --audit-span $SPAN "* ]]; }; then
    echo "$u: already audited"; continue
  fi
  p=$(printf '%s' "$line" | grep -oE -- "--listen[= ][^ ]+" | sed -E "s/.*://")
  todo+=("$u") files+=("$f") ports+=("$p")
done

changed=() in_flight=""
restore() {
  local c
  for c in ${changed[@]+"${changed[@]}"}; do
    if [ -f "$c.bak-audit" ]; then cat "$c.bak-audit" >"$c"; else rm -f "$c"; fi
  done
  systemctl daemon-reload || true
  systemctl restart "$in_flight" || true
  echo "STOP: $in_flight did not come back ready and audited, so its files were restored and it was restarted; journalctl -u $in_flight says why. Units audited before it stay audited" >&2
}
trap '[ -z "$in_flight" ] || restore' EXIT

for i in ${todo[@]+"${!todo[@]}"}; do
  u=${todo[$i]} f=${files[$i]} p=${ports[$i]}
  envf=$ENV_DIR/audit-$u.env dropin=$UNIT_DIR/$u.service.d/50-audit.conf
  changed=()
  mkdir -p "$ENV_DIR" "$UNIT_DIR/$u.service.d"
  edit=()
  for c in "$UNIT_DIR/$u.service" "$UNIT_DIR/$u.service.d"/*.conf; do
    [ -f "$c" ] && [ "$c" != "$dropin" ] || continue
    if has_argument "$c" || { [ "$c" = "$f" ] && [ -n "$SPAN" ]; }; then edit+=("$c"); fi
  done
  # Backups may hold the old URL or the old env file, so they are 0600.
  for c in ${edit[@]+"${edit[@]}"} "$envf" "$dropin"; do
    rm -f "$c.bak-audit"
    [ ! -f "$c" ] || (umask 077; cat "$c" >"$c.bak-audit")
  done
  in_flight=$u
  for c in ${edit[@]+"${edit[@]}"}; do
    changed+=("$c")
    tmp=$(mktemp)
    active=0; [ "$c" != "$f" ] || active=1
    rewrite "$c" $active >"$tmp"
    cat "$tmp" >"$c"; rm -f "$tmp"
  done
  changed+=("$envf" "$dropin")
  (umask 077; printf 'NUTHATCH_AUDIT_RPC=%s\n' "$AUDIT" >"$envf")
  chmod 600 "$envf"
  printf '[Service]\nEnvironmentFile=%s\n' "$envf" >"$dropin"
  chmod 644 "$dropin"
  systemctl daemon-reload
  systemctl restart "$u"
  ready=""
  for _ in $(seq 1 60); do
    if curl -sf -m 3 "http://127.0.0.1:$p/ready" | grep -q '"ready":true'; then ready=1; break; fi
    sleep 5
  done
  [ -n "$ready" ] && curl -sf -m 5 "http://127.0.0.1:$p/metrics" | grep "^nuthatch_audit_ranges_total" >/dev/null || exit 1
  in_flight=""
  # A backup or env file that kept an old argument or URL has served its purpose.
  for c in "${changed[@]}"; do
    [ ! -f "$c.bak-audit" ] || ! grep -qE -- '--audit-rpc|^NUTHATCH_AUDIT_RPC=' "$c.bak-audit" || rm -f "$c.bak-audit"
  done
  for c in "$UNIT_DIR/$u.service"*bak* "$UNIT_DIR/$u.service.d"/*bak*; do
    [ -f "$c" ] && grep -q -- '--audit-rpc' "$c" || continue
    chmod 600 "$c"; echo "$u: $c still holds an old --audit-rpc; made 0600, delete it once you are content"
  done
  echo "$u: audited against $ah, URL in $envf"
done
} </dev/null
BOX
} | ssh "$host" bash -s

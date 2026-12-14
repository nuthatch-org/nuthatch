#!/usr/bin/env bash
# Decide the merge-queue `Jules approval` from the PR head's own verdict (pr-review.yml `queue`).
#
#   jules-queue-verdict.sh --verdict V [--head SHA --author LOGIN --reviews FILE --permissions FILE]
#
# Prints one line, `success: <reason>` or `failure: <reason>`, and exits 0 only for success.
# Anything it cannot read or does not recognise is a failure: the queue fails closed.
#
# - `success` passes and `failure` / `missing` / anything else fails, exactly as before.
# - `neutral` is what the `untrusted` job posts on a PR Jules deliberately did not review (a fork, or
#   an author outside OWNER/MEMBER/COLLABORATOR). Neutral satisfies the PR's required check, but the
#   queue used to read it as failure and eject the PR every time. It now passes only when a
#   maintainer has approved that exact head:
#     * the reviewer's latest APPROVED / CHANGES_REQUESTED / DISMISSED review is APPROVED,
#     * its `commit_id` is the PR's current head (an approval of an older push does not count),
#     * the reviewer is not the PR author, and
#     * the reviewer's repository permission is admin, maintain or write;
#   and no reviewer whose permission is anything but none/read/triage (an unknown or failed lookup
#   included) has CHANGES_REQUESTED as their latest review.
#
# `--reviews` is the PR's reviews from `GET /repos/{repo}/pulls/{n}/reviews`, as JSON lines or
# arrays, in API (chronological) order. `--permissions` is one `login<TAB>permission` line per
# reviewer, from `GET /repos/{repo}/collaborators/{login}/permission` (`error` when that failed).
#
# A `/approve` comment is deliberately not accepted: nothing in a comment ties it to a head sha
# (commit dates are author-controlled, and the push time is not in the PR API), so an approving
# review is the one supported path.
set -euo pipefail

verdict="" head="" author="" reviews="" perms=""
fail() { echo "failure: $*"; exit 1; }

while [ $# -gt 0 ]; do
  case "$1" in
    --verdict) verdict="${2-}"; shift 2 || fail "usage: --verdict needs a value" ;;
    --head) head="${2-}"; shift 2 || fail "usage: --head needs a value" ;;
    --author) author="${2-}"; shift 2 || fail "usage: --author needs a value" ;;
    --reviews) reviews="${2-}"; shift 2 || fail "usage: --reviews needs a value" ;;
    --permissions) perms="${2-}"; shift 2 || fail "usage: --permissions needs a value" ;;
    *) fail "usage: unknown argument" ;;
  esac
done

login_re='^[A-Za-z0-9-]+(\[bot\])?$'

[[ "$verdict" =~ ^[a-z_]+$ ]] || fail "Jules approval verdict is not a recognised value"
case "$verdict" in
  success) echo "success: Jules approval is success"; exit 0 ;;
  neutral) ;;
  *) fail "Jules approval is $verdict" ;;
esac

[[ "$head" =~ ^[0-9a-f]{40}$ ]] || fail "neutral verdict, but the PR head sha is malformed"
[[ "$author" =~ $login_re ]] || fail "neutral verdict, but the PR author login is malformed"
[ -n "$reviews" ] && [ -r "$reviews" ] || fail "neutral verdict, but no reviews file was supplied"
[ -n "$perms" ] && [ -r "$perms" ] || fail "neutral verdict, but no permissions file was supplied"

# One `login<TAB>permission` per line, nothing else.
if grep -qvE '^[A-Za-z0-9-]+(\[bot\])?	[a-z_]+$' "$perms"; then
  fail "neutral verdict, but the permissions file is malformed"
fi

if ! out="$(jq -rn --rawfile perms "$perms" --arg head "$head" --arg author "$author" \
             --arg login_re "$login_re" '
  def bad($why): error("malformed reviews: " + $why);
  def low: ascii_downcase;

  [inputs | if type == "array" then .[] else . end] as $all
  | ($perms | split("\n") | map(select(length > 0) | split("\t") | {key: (.[0] | low), value: .[1]})
     | from_entries) as $perm
  | $all
  | map(if type != "object" then bad("a review is not an object")
        elif (.state | type) != "string" then bad("a review has no state")
        elif .user == null then .
        elif (.user | type) != "object" or (.user.login | type) != "string" then bad("a review has no user login")
        elif (.user.login | test($login_re) | not) then bad("a reviewer login is not a GitHub login")
        else . end)
  | to_entries
  | map(.value + {_i: .key})
  # A deleted account (user null) can neither approve nor block. COMMENTED and PENDING do not
  # change a reviewer`s standing, which is how GitHub itself reads them.
  | map(select(.user != null and (.state as $s | ["APPROVED", "CHANGES_REQUESTED", "DISMISSED"] | index($s))))
  | map(if (.submitted_at | type) != "string" then bad("a review has no submitted_at") else . end)
  | group_by(.user.login | low)
  | map(sort_by(.submitted_at, ._i) | last)
  | map(. + {_perm: ($perm[.user.login | low] // "unrecorded")})
  | ([.[] | select(.state == "CHANGES_REQUESTED")
           | select(._perm as $p | ["none", "read", "triage"] | index($p) | not)
           | .user.login]) as $blockers
  | ([.[] | select(.state == "APPROVED" and .commit_id == $head)
           | select((.user.login | low) != ($author | low))
           | select(._perm as $p | ["admin", "maintain", "write"] | index($p))
           | .user.login]) as $approvers
  | if ($blockers | length) > 0 then
      "failure: neutral verdict, and changes are requested by " + ($blockers | join(", "))
    elif ($approvers | length) == 0 then
      "failure: neutral verdict (not reviewed by Jules) and no maintainer has approved head " + $head[0:12]
    else
      "success: neutral verdict (not reviewed by Jules); head " + $head[0:12] + " approved by " + ($approvers | join(", "))
    end
' "$reviews" 2>&1)"; then
  fail "neutral verdict, but the reviews could not be read (${out##*: })"
fi

echo "$out"
[[ "$out" == success:* ]]

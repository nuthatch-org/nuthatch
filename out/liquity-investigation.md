# Liquity subgraph import investigation (incomplete)

The checkout and freshly fetched origin/main both resolve to
bd970b5c05e0a1bf55144ed04fee1f808adc3376.

GitHub CLI open issue and PR searches returned HTTP 401 Requires authentication.
The worker brief requires stopping at a login wall, so no alternate access was attempted.

No reproduction or fix was completed. No nuthatch dev process was started.
The nuthatch executable was not found on PATH. The advertised .cargo/config.toml
was absent; cargo bloodrust worktree status reported shared=false and zero local target bytes.

## Unfiled issue draft

Provisional title: Subgraph import may emit a factory rule rejected by dev

The brief reports that released 5.25.6 imported Liquity with ABIs copied into
place, but dev rejected the generated factory rule. This report has not been
independently reproduced. Do not file until reproduction and duplicate searches
are complete.

Source to investigate: https://github.com/liquity/dev/tree/main/packages/subgraph

Remaining work: search open issues and PRs, reproduce in an empty temporary
directory with a throwaway HOME, compare current main, and add a focused regression
test and fix if still broken. No implementation patch exists yet.

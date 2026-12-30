# RPC node refresh

Ported PR #3453 (`d99c3962e966671f513a8c3baadfda9a60caf1ab`) onto origin/main (`bd970b5c05e0a1bf55144ed04fee1f808adc3376`) in `/tmp/rpc-refresh.9zdFBg`, then applied the staged patch to the assigned worker branch. The sole conflict was decode/src/lib.rs: retained both fast_hex and reencode exports.

Patch: [rpc-node-refresh.patch](rpc-node-refresh.patch). Test output: [rpc-node-refresh-tests.log](rpc-node-refresh-tests.log). CI output: [rpc-node-refresh-ci.log](rpc-node-refresh-ci.log).

Read inspection confirms configured-contract and stored topic0 checks, explicit range bounds, decode-failure metadata refusal, generation checks, and complete_rows rejection of truncation and degraded tables remain present. No completeness guard was removed.

Validation is incomplete. The fleet release-dev profile was missing. A command-line inherited release profile started compiling into the temporary workspace, but was interrupted when concurrent CI encountered a permission error. CI passed agents-check and crate-sbom, then cargo deny could not acquire its advisory database lock on a read-only path. No workaround was attempted for that permission error. Neither RPC tests nor the live HTTP demo completed.

## Reproduction and tiny-nest demo

On a build-capable machine with the fleet shared cache/profile configured:

```sh
cargo test --profile release-dev -p nuthatch-decode reencode -- --nocapture
cargo test --profile release-dev --lib node_rpc -- --nocapture
cargo test --profile release-dev --test it node_rpc -- --nocapture
yatr run --agent ci
```

The node_rpc integration fixture is the local end-to-end demo: it creates a temporary USDC nest, ingests blocks 1 through 20, seals through block 10, and starts real loopback HTTP servers for the nest and a recording upstream. The covered-filter test posts eth_getLogs, compares every raw log field to the tape and asserts zero upstream requests. The forwarding test posts an out-of-range eth_getLogs request, asserts the upstream error and verifies the unchanged forwarded request; it also exercises a mixed local/forwarded batch. The decode-failure test covers sealed and hot failures. These are instructions and expected assertions, not measured results from this job.

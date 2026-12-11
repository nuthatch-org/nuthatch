//! `init --from-subgraph` on the Compound v2 subgraph (found in the migration-page cold test).
//!
//! Its ABIs are pre-0.4.22 files: the Comptroller lists `constructor` twice (alloy: `duplicate field
//! self.constructor`) and the cToken lists `NewReserveFactor(uint256,uint256)` twice (two tables of
//! one name, refused as "declared twice"). The fixture is a cut-down copy of that manifest and those
//! two ABIs, read from disk, so the test needs no network.

use std::process::{Command, Stdio};

const MANIFEST: &str = r#"specVersion: 0.0.2
schema:
  file: ./schema.graphql
dataSources:
  - kind: ethereum/contract
    name: Comptroller
    network: mainnet
    source:
      address: "0x3d9819210A31b4961b30EF54bE2aeD79B9c9Cd3B"
      abi: Comptroller
      startBlock: 7700000
    mapping:
      kind: ethereum/events
      apiVersion: 0.0.4
      language: wasm/assemblyscript
      file: ./src/comptroller.ts
      entities:
        - Market
      abis:
        - name: Comptroller
          file: ./abis/comptroller.json
        - name: CToken
          file: ./abis/ctoken.json
      eventHandlers:
        - event: MarketListed(address)
          handler: handleMarketListed
templates:
  - name: CToken
    kind: ethereum/contract
    network: mainnet
    source:
      abi: CToken
    mapping:
      kind: ethereum/events
      apiVersion: 0.0.4
      language: wasm/assemblyscript
      file: ./src/ctoken.ts
      entities:
        - Market
      abis:
        - name: CToken
          file: ./abis/ctoken.json
      eventHandlers:
        - event: NewReserveFactor(uint256,uint256)
          handler: handleNewReserveFactor
"#;

const CONSTRUCTOR: &str =
    r#"{"type":"constructor","inputs":[],"payable":false,"stateMutability":"nonpayable"}"#;
const MARKET_LISTED: &str = r#"{"type":"event","name":"MarketListed","anonymous":false,"inputs":[{"name":"cToken","type":"address","indexed":false}]}"#;
const NEW_RESERVE_FACTOR: &str = r#"{"type":"event","name":"NewReserveFactor","anonymous":false,"inputs":[{"name":"oldReserveFactorMantissa","type":"uint256","indexed":false},{"name":"newReserveFactorMantissa","type":"uint256","indexed":false}]}"#;

#[test]
fn a_manifest_whose_abis_repeat_a_constructor_and_an_event_still_scaffolds() {
    let tmp = tempfile::tempdir().unwrap();
    let sg = tmp.path().join("sg");
    std::fs::create_dir_all(sg.join("abis")).unwrap();
    std::fs::write(sg.join("subgraph.yaml"), MANIFEST).unwrap();
    std::fs::write(
        sg.join("abis/comptroller.json"),
        format!("[{CONSTRUCTOR},{CONSTRUCTOR},{MARKET_LISTED}]"),
    )
    .unwrap();
    std::fs::write(
        sg.join("abis/ctoken.json"),
        format!("[{NEW_RESERVE_FACTOR},{NEW_RESERVE_FACTOR}]"),
    )
    .unwrap();
    let nest = tmp.path().join("nest");

    let out = Command::new(env!("CARGO_BIN_EXE_nuthatch"))
        .args(["init", "--from-subgraph"])
        .arg(sg.join("subgraph.yaml"))
        .arg("--dir")
        .arg(&nest)
        .args(["--ipfs", "http://127.0.0.1:1/never/"])
        .env("DO_NOT_TRACK", "1")
        .stdin(Stdio::null())
        .output()
        .expect("run nuthatch");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(out.status.success(), "init --from-subgraph failed:\n{text}");
    assert!(nest.join("nuthatch.toml").is_file(), "{text}");
    assert!(
        nuthatch::config::Config::load(&nest).is_ok(),
        "the scaffolded nest must load:\n{text}"
    );
}

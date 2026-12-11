//! `init --from-subgraph` on a manifest whose ABI files are Hardhat/Foundry artifacts
//! (`{"_format":..,"contractName":..,"abi":[..],"bytecode":..}`), as Aave v3 and Balancer v2 ship
//! them. graph-node reads the `abi` member; init used to fail with
//! `invalid type: map, expected a valid JSON ABI sequence`. Local files only, no network.

use std::process::{Command, Stdio};

const MANIFEST: &str = r#"specVersion: 0.0.5
schema:
  file: ./schema.graphql
dataSources:
  - kind: ethereum/contract
    name: Token
    network: mainnet
    source:
      address: "0x3d9819210A31b4961b30EF54bE2aeD79B9c9Cd3B"
      abi: Token
      startBlock: 7700000
    mapping:
      kind: ethereum/events
      apiVersion: 0.0.5
      language: wasm/assemblyscript
      file: ./src/token.ts
      entities:
        - Transfer
      abis:
        - name: Token
          file: ./abis/Token.json
      eventHandlers:
        - event: Ping(address)
          handler: handlePing
"#;

const ARTIFACT: &str = r#"{"_format":"hh-sol-artifact-1","contractName":"Token","sourceName":"Token.sol","abi":[{"type":"event","name":"Ping","anonymous":false,"inputs":[{"name":"who","type":"address","indexed":false}]}],"bytecode":"0x"}"#;

#[test]
fn a_manifest_whose_abi_file_is_a_build_artifact_still_scaffolds() {
    let tmp = tempfile::tempdir().unwrap();
    let sg = tmp.path().join("sg");
    std::fs::create_dir_all(sg.join("abis")).unwrap();
    std::fs::write(sg.join("subgraph.yaml"), MANIFEST).unwrap();
    std::fs::write(sg.join("abis/Token.json"), ARTIFACT).unwrap();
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
    let vendored: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(nest.join("abis/token.json")).expect("vendored ABI"),
    )
    .unwrap();
    assert!(
        vendored.is_array(),
        "the vendored ABI must be the bare array:\n{text}"
    );
    assert!(nuthatch::config::Config::load(&nest).is_ok(), "{text}");
}

/// A template no event creates is warned about under the name `[[factories]] template =` takes
/// (`a_token`, as written to nuthatch.toml), not the manifest's `AToken`.
#[test]
fn the_unresolved_template_warning_uses_the_toml_name() {
    let tmp = tempfile::tempdir().unwrap();
    let sg = tmp.path().join("sg");
    std::fs::create_dir_all(sg.join("abis")).unwrap();
    let manifest = format!(
        "{MANIFEST}templates:\n  - name: AToken\n    kind: ethereum/contract\n    network: mainnet\n    source:\n      abi: Token\n    mapping:\n      kind: ethereum/events\n      apiVersion: 0.0.5\n      language: wasm/assemblyscript\n      file: ./src/a.ts\n      entities:\n        - Transfer\n      abis:\n        - name: Token\n          file: ./abis/Token.json\n      eventHandlers:\n        - event: Ping(address)\n          handler: handlePing\n"
    );
    std::fs::write(sg.join("subgraph.yaml"), manifest).unwrap();
    std::fs::write(sg.join("abis/Token.json"), ARTIFACT).unwrap();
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
    assert!(out.status.success(), "{text}");
    assert!(text.contains("template `a_token`"), "{text}");
    assert!(!text.contains("template `AToken`"), "{text}");
}

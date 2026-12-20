//! #3322 - the nuthatch-query skill must index the standard ERC-20 Transfer(address,address,uint256).
//! LINK's Sourcify ABI declares only the ERC-677 overload, so `events = ["Transfer"]` bound to it and the
//! nest held ~0.15% of the transfers. These pin `erc20_transfer.sh` offline (needs `jq`, like the skill).

use std::path::PathBuf;
use std::process::Command;

fn run(abi: &str) -> (String, i32, serde_json::Value) {
    let dir = tempfile::tempdir().unwrap();
    let f = dir.path().join("abi.json");
    std::fs::write(&f, abi).unwrap();
    let script =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("skills/nuthatch-query/erc20_transfer.sh");
    let out = Command::new("bash")
        .arg(script)
        .arg(&f)
        .output()
        .expect("bash");
    let after = std::fs::read_to_string(&f).unwrap();
    (
        String::from_utf8_lossy(&out.stdout).trim().to_string(),
        out.status.code().unwrap_or(-1),
        serde_json::from_str(&after).unwrap_or(serde_json::Value::Null),
    )
}

fn transfers(abi: &serde_json::Value) -> Vec<usize> {
    abi.as_array()
        .unwrap()
        .iter()
        .filter(|e| e["type"] == "event" && e["name"] == "Transfer")
        .map(|e| e["inputs"].as_array().unwrap().len())
        .collect()
}

const ERC677: &str = r#"[{"type":"event","name":"Transfer","anonymous":false,"inputs":[
 {"name":"from","type":"address","indexed":true},{"name":"to","type":"address","indexed":true},
 {"name":"value","type":"uint256","indexed":false},{"name":"data","type":"bytes","indexed":false}]},
 {"type":"event","name":"Approval","anonymous":false,"inputs":[]}]"#;

#[test]
fn erc677_only_abi_gets_the_standard_entry_as_the_only_transfer() {
    let (s, code, abi) = run(ERC677);
    assert_eq!((s.as_str(), code), ("injected", 0));
    assert_eq!(transfers(&abi), vec![3]);
    assert!(abi
        .as_array()
        .unwrap()
        .iter()
        .any(|e| e["name"] == "Approval"));
}

#[test]
fn abi_with_both_overloads_keeps_only_the_erc20_one() {
    let both = r#"[{"type":"event","name":"Transfer","inputs":[
 {"name":"a","type":"address","indexed":true},{"name":"b","type":"address","indexed":true},
 {"name":"c","type":"uint256","indexed":false},{"name":"d","type":"bytes","indexed":false}]},
 {"type":"event","name":"Transfer","inputs":[
 {"name":"from","type":"address","indexed":true},{"name":"to","type":"address","indexed":true},
 {"name":"amount","type":"uint256","indexed":false}]}]"#;
    let (s, code, abi) = run(both);
    assert_eq!((s.as_str(), code), ("ok", 0));
    assert_eq!(transfers(&abi), vec![3]);
    assert_eq!(
        abi[0]["inputs"][2]["name"], "amount",
        "the token's own ERC-20 entry is kept"
    );
}

#[test]
fn a_standard_abi_is_unchanged() {
    let std_abi = r#"[{"type":"event","name":"Transfer","inputs":[
 {"name":"from","type":"address","indexed":true},{"name":"to","type":"address","indexed":true},
 {"name":"value","type":"uint256","indexed":false}]}]"#;
    let (s, _, abi) = run(std_abi);
    assert_eq!(s, "ok");
    assert_eq!(
        abi,
        serde_json::from_str::<serde_json::Value>(std_abi).unwrap()
    );
}

#[test]
fn an_abi_that_cannot_be_patched_is_refused_and_left_alone() {
    let (s, code, _) = run(r#"{"abi":[]}"#);
    assert_eq!(code, 3);
    assert!(s.starts_with("unfixable:"), "{s}");
}

fn parse_only(args: &[&str]) -> String {
    parse_window(args, "", 0)
}

fn parse_window(args: &[&str], rpc: &str, code: i32) -> String {
    let script = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("skills/nuthatch-query/query.sh");
    let out = Command::new("bash")
        .arg(script)
        .args(args)
        .env("NUTHATCH_QUERY_PARSE_ONLY", "1")
        .env("NUTHATCH_RPC", rpc)
        .output()
        .expect("bash");
    assert_eq!(out.status.code(), Some(code), "{args:?}");
    String::from_utf8_lossy(&out.stdout).to_string()
}

#[test]
fn arbitrum_is_an_alias_for_arbitrum_one() {
    let a = parse_only(&["prepare", "GRT", "3", "arbitrum"]);
    let b = parse_only(&["prepare", "GRT", "3", "arbitrum-one"]);
    assert!(a.contains("chain=arbitrum-one"), "{a}");
    assert_eq!(a, b);
}

#[test]
fn every_event_gets_its_own_table_for_the_row_counts() {
    let o = parse_only(&["GRT", "3", "arbitrum", "TokensDelegated,TokensUndelegated"]);
    assert!(o.contains("table=x__tokens_delegated"), "{o}");
    assert!(o.contains("table=x__tokens_undelegated"), "{o}");
}

#[test]
fn busy_mainnet_tokens_default_to_one_day_only_on_public_rpcs() {
    for token in [
        "usdc",
        "USDT",
        "WETH",
        "0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48",
    ] {
        assert!(parse_only(&["prepare", token]).contains("days=1\n"));
    }
    assert!(parse_only(&["PEPE"]).contains("days=7\n"));
    assert!(parse_only(&["USDC", "", "arbitrum"]).contains("days=7\n"));
    assert!(parse_window(&["USDC"], "https://rpc.invalid", 0).contains("days=7\n"));
}

#[test]
fn explicit_windows_are_preserved_or_refused_before_indexing() {
    assert!(parse_only(&["USDC", "3"]).contains("days=3\n"));
    for days in ["4", "7"] {
        let refusal = parse_window(&["prepare", "USDC", days], "", 1);
        assert!(refusal.contains("NUTHATCH_RPC"), "{refusal}");
    }
    assert!(parse_window(&["USDC", "10"], "https://rpc.invalid", 0).contains("days=10\n"));
}

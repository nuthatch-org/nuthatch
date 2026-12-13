//! A failed RPC call must never be cached as a wallet age, and must read as "age unknown", not "old"
//! (QA on #3316). pm.sh is a script, so its helper functions are cut out by name and run in bash
//! against an RPC URL that refuses connections. No network.

use std::path::PathBuf;
use std::process::Command;

const ADDR: &str = "0x1111111111111111111111111111111111111111";

#[test]
fn failing_rpc_caches_nothing_and_wallet_is_unknown() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let pm = root.join("skills/nuthatch-query/polymarket/pm.sh");
    let dir = tempfile::tempdir().unwrap();
    let ages = dir.path().join("ages.cache");
    // Functions we need, by start-of-line name; each ends at the first line that is exactly "}" or is one-line.
    let script = format!(
        r#"set -uo pipefail
src=$(cat "{pm}")
fn() {{ awk -v n="$1" 'index($0, n "(){{") == 1 {{p=1}} p {{print}} p && /^}}$/ {{exit}} p && /}}$/ && !/^ / {{exit}}' <<<"$src"; }}
for f in rpcq hex iso wallet_age; do eval "$(fn $f)"; done
rpc=http://127.0.0.1:1; ages="{ages}"; tip=100
out=$(wallet_age {addr}); st=$?
echo "status=$st out=[$out]"
[ -f "$ages" ] && echo "cache_bytes=$(wc -c < "$ages" | tr -d ' ')" || echo cache_bytes=0
"#,
        pm = pm.display(),
        ages = ages.display(),
        addr = ADDR
    );
    let o = Command::new("bash")
        .arg("-c")
        .arg(script)
        .env("NUTHATCH_PM_RETRIES", "1")
        .output()
        .unwrap();
    let so = String::from_utf8_lossy(&o.stdout);
    assert!(
        so.contains("status=1"),
        "wallet_age must fail: {so}\n{}",
        String::from_utf8_lossy(&o.stderr)
    );
    assert!(
        so.contains("out=[]"),
        "nothing may be printed as an age: {so}"
    );
    assert!(so.contains("cache_bytes=0"), "nothing may be cached: {so}");

    // The callers report it as unknown rather than old.
    let text = std::fs::read_to_string(&pm).unwrap();
    assert!(text.contains("age unknown"), "pm.sh must say 'age unknown'");
    assert!(
        text.contains("fresh=unknown"),
        "alerts must flag unknown ages"
    );
}

#[test]
fn no_hardcoded_polygon_provider() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let pm = std::fs::read_to_string(root.join("skills/nuthatch-query/polymarket/pm.sh")).unwrap();
    assert!(
        !pm.contains("drpc"),
        "REVIEW.md allows only GraphOps or Alchemy as hard-coded providers"
    );
    let sk = Command::new("bash")
        .arg(root.join("skills/nuthatch-query/polymarket/pm.sh"))
        .arg("buyers")
        .env_remove("NUTHATCH_POLYGON_RPC")
        .env_remove("ALCHEMY_API_KEY")
        .output()
        .unwrap();
    assert!(!sk.status.success());
    assert!(String::from_utf8_lossy(&sk.stderr).contains("NUTHATCH_POLYGON_RPC"));
}

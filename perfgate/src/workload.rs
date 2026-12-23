//! The measured work. Inputs are generated, never fetched, so a count moves only when code does.

use anyhow::{Context, Result};
use nuthatch_decode::registry::{ContractSpec, DecodeRegistry, DecodedRow};
use nuthatch_decode::rpc::Log;
use serde_json::{json, Value};

pub const CASES: [&str; 3] = ["decode", "nomatch", "seal"];
const LOGS: u64 = 5_000;
const ABI: &str = r#"[{"type":"event","name":"Transfer","anonymous":false,"inputs":[
    {"name":"from","type":"address","indexed":true},
    {"name":"to","type":"address","indexed":true},
    {"name":"value","type":"uint256","indexed":false}]}]"#;
const TOKEN: &str = "0x00000000000000000000000000000000000000aa";
const TRANSFER: &str = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef";

// Callgrind zeroes its counters on entering the first and dumps them on entering the second.
// Entry only: `--toggle-collect` also needs the return, which it misses on aarch64, so the
// checksumming was counted too.
#[no_mangle]
#[inline(never)]
pub fn perfgate_start() {
    std::hint::black_box(1);
}

#[no_mangle]
#[inline(never)]
pub fn perfgate_stop() {
    std::hint::black_box(2);
}

fn measured<T>(work: impl FnOnce() -> T) -> T {
    perfgate_start();
    let out = work();
    perfgate_stop();
    // Used after the call, so it is never a tail jump, which callgrind does not see.
    std::hint::black_box(out)
}

fn logs() -> Vec<Log> {
    (0..LOGS)
        .map(|i| Log {
            address: TOKEN.into(),
            topics: vec![
                TRANSFER.into(),
                format!("0x{:064x}", i % 97 + 1),
                format!("0x{:064x}", i % 89 + 1),
            ],
            data: format!("0x{:064x}", u128::from(i) * 1_000_000_007),
            block_number: 1_000 + i / 50,
            block_hash: format!("0x{:064x}", 1_000 + i / 50),
            tx_hash: format!("0x{i:064x}"),
            log_index: i % 50,
            tx_index: Some(i % 50),
        })
        .collect()
}

/// One log in 100 is ours; the rest alternate between an unknown event and another contract's
/// `Transfer`.
fn mostly_unmatched() -> Vec<Log> {
    let mut logs = logs();
    for (i, log) in logs.iter_mut().enumerate() {
        match i % 100 {
            0 => {}
            n if n % 2 == 0 => log.topics[0] = format!("0x{:064x}", i),
            _ => log.address = format!("0x{:040x}", i),
        }
    }
    logs
}

fn decode(registry: &DecodeRegistry, logs: &[Log]) -> Result<Vec<DecodedRow>> {
    logs.iter()
        .map(|log| registry.decode(log)?.context("fixture log did not decode"))
        .collect()
}

/// Run one case and return its output bytes, the thing the receipt's checksum covers.
pub fn run(case: &str) -> Result<Vec<u8>> {
    let registry = DecodeRegistry::build(vec![ContractSpec {
        alias: "token".into(),
        address: TOKEN.parse()?,
        abi: nuthatch_decode::abi::parse_str(ABI)?,
        events: Vec::new(),
    }])?;
    let logs = logs();
    match case {
        "decode" => {
            let rows = measured(|| decode(&registry, &logs))?;
            let json: Vec<Value> = rows.iter().map(DecodedRow::to_json).collect();
            Ok(serde_json::to_vec(&json!(json))?)
        }
        "nomatch" => {
            let logs = mostly_unmatched();
            let rows = measured(|| {
                logs.iter()
                    .filter_map(|log| registry.decode(log).transpose())
                    .collect::<Result<Vec<_>>>()
            })?;
            let json: Vec<Value> = rows.iter().map(DecodedRow::to_json).collect();
            Ok(serde_json::to_vec(&json!(json))?)
        }
        "seal" => {
            let mut rows: Vec<Value> = decode(&registry, &logs)?
                .iter()
                .map(DecodedRow::to_json)
                .collect();
            // Reversed, so the sort sealing does is part of the measurement.
            rows.reverse();
            measured(|| nuthatch_seal::seal_rows(&mut rows))
        }
        other => anyhow::bail!("unknown case `{other}`"),
    }
}

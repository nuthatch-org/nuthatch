//! Release-mode microbench for `DecodeRegistry::decode` over 5,000 Transfer logs (same shape as perfgate).

use nuthatch_decode::abi;
use nuthatch_decode::registry::{ContractSpec, DecodeRegistry};
use nuthatch_decode::rpc::Log;
use std::hint::black_box;
use std::time::{Duration, Instant};

const LOGS: u64 = 5_000;
const ABI: &str = r#"[{"type":"event","name":"Transfer","anonymous":false,"inputs":[
    {"name":"from","type":"address","indexed":true},
    {"name":"to","type":"address","indexed":true},
    {"name":"value","type":"uint256","indexed":false}]}]"#;
const TOKEN: &str = "0x00000000000000000000000000000000000000aa";
const TRANSFER: &str = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef";

fn fixture_logs() -> Vec<Log> {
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

fn median(mut samples: Vec<Duration>) -> Duration {
    samples.sort();
    samples[samples.len() / 2]
}

fn main() {
    let registry = DecodeRegistry::build(vec![ContractSpec {
        alias: "token".into(),
        address: TOKEN.parse().unwrap(),
        abi: abi::parse_str(ABI).unwrap(),
        events: Vec::new(),
    }])
    .unwrap();
    let logs = fixture_logs();

    // Warmup
    for log in &logs {
        let _ = black_box(registry.decode(log).unwrap());
    }

    let runs = 7usize;
    let mut samples = Vec::with_capacity(runs);
    for _ in 0..runs {
        let t0 = Instant::now();
        let mut n = 0u64;
        for log in &logs {
            n += black_box(registry.decode(log).unwrap()).is_some() as u64;
        }
        assert_eq!(n, LOGS);
        samples.push(t0.elapsed());
    }
    let med = median(samples);
    let ns_per_log = med.as_nanos() as f64 / LOGS as f64;
    let logs_per_sec = LOGS as f64 / med.as_secs_f64();
    println!(
        "decode_hot: logs={LOGS} median={:.3?} {:.0} logs/s {:.1} ns/log",
        med, logs_per_sec, ns_per_log
    );
}

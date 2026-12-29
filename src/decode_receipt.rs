//! CLI receipt for `DecodeRegistry::decode` over 5,000 Transfer logs (same shape as perfgate).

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

pub fn run() -> anyhow::Result<()> {
    let registry = DecodeRegistry::build(vec![ContractSpec {
        alias: "token".into(),
        address: TOKEN.parse()?,
        abi: abi::parse_str(ABI)?,
        events: Vec::new(),
    }])?;
    let logs = fixture_logs();
    let decode = || -> anyhow::Result<()> {
        for log in &logs {
            anyhow::ensure!(
                black_box(registry.decode(log)?).is_some(),
                "missing decoded log"
            );
        }
        Ok(())
    };
    decode()?;
    let mut samples = Vec::new();
    for _ in 0..7 {
        let start = Instant::now();
        decode()?;
        samples.push(start.elapsed());
    }
    let wall = median(samples).as_secs_f64();
    let peak = peak_rss_bytes()?;
    let size = footprint_bytes()?;
    println!("{}", receipt(size, peak, wall));
    Ok(())
}

fn receipt(size: u64, peak: u64, wall: f64) -> serde_json::Value {
    serde_json::json!({
        "case": "erc20_transfer_decode", "logs_per_run": LOGS, "runs": 7,
        "binary_with_shared_libs_bytes": size,
        "peak_rss_bytes": peak,
        "median_logs_per_sec": LOGS as f64 / wall,
        "median_wall_seconds": wall,
        "rss_scope": "process_lifetime",
        "timing_scope": "decode_only"
    })
}

fn peak_rss_bytes() -> anyhow::Result<u64> {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
    // getrusage initialises the structure on success.
    anyhow::ensure!(
        unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) } == 0,
        "getrusage failed: {}",
        std::io::Error::last_os_error()
    );
    let rss = unsafe { usage.assume_init() }.ru_maxrss as u64;
    Ok(if cfg!(target_os = "macos") {
        rss
    } else {
        rss * 1024
    })
}

fn footprint_bytes() -> anyhow::Result<u64> {
    let mut paths = std::collections::BTreeSet::new();
    paths.insert(std::fs::canonicalize(std::env::current_exe()?)?);
    #[cfg(target_os = "linux")]
    for line in std::fs::read_to_string("/proc/self/maps")?.lines() {
        if let Some(start) = line.find('/') {
            let path = &line[start..];
            if path.contains(".so") {
                paths.insert(std::fs::canonicalize(path)?);
            }
        }
    }
    #[cfg(target_os = "macos")]
    {
        unsafe extern "C" {
            fn _dyld_image_count() -> u32;
            fn _dyld_get_image_name(index: u32) -> *const libc::c_char;
        }
        // dyld owns these NUL-terminated names for the lifetime of each loaded image.
        for index in 0..unsafe { _dyld_image_count() } {
            let name = unsafe { std::ffi::CStr::from_ptr(_dyld_get_image_name(index)) };
            paths.insert(
                std::fs::canonicalize(std::path::Path::new(std::ffi::OsStr::new(name.to_str()?)))
                    .map_err(|e| {
                    anyhow::anyhow!(
                        "cannot size loaded image {} (possibly in dyld shared cache): {e}",
                        name.to_string_lossy()
                    )
                })?,
            );
        }
    }
    paths
        .iter()
        .try_fold(0u64, |sum, path| Ok(sum + std::fs::metadata(path)?.len()))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn output_shape() {
        let value: serde_json::Value =
            serde_json::from_str(&receipt(123, 456, 0.01).to_string()).unwrap();
        assert_eq!(value["runs"], 7);
        assert_eq!(value["logs_per_run"], 5000);
        assert_eq!(value["binary_with_shared_libs_bytes"], 123);
        assert_eq!(value["peak_rss_bytes"], 456);
        assert_eq!(value["median_wall_seconds"], 0.01);
        assert_eq!(value["median_logs_per_sec"], 500_000.0);
    }
}

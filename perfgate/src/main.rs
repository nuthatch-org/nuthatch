//! `perfgate check` counts each case under callgrind and judges it against `bench/receipts/`.
//! `perfgate record` rewrites those receipts. Both need Linux and valgrind.
//! `perfgate run <case>` is what callgrind runs.

mod receipt;
mod workload;

use anyhow::{bail, ensure, Context, Result};
use receipt::{judge, Receipt, Verdict};
use std::path::{Path, PathBuf};
use std::process::Command;

fn committed_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../bench/receipts")
}

fn sha256(case: &str) -> Result<String> {
    Ok(nuthatch_seal::content_hash(&workload::run(case)?))
}

fn stdout(command: &mut Command) -> Result<String> {
    let out = command.output().with_context(|| format!("{command:?}"))?;
    ensure!(
        out.status.success(),
        "{command:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(String::from_utf8(out.stdout)?.trim().to_string())
}

fn measure(case: &str, scratch: &Path) -> Result<Receipt> {
    let out = scratch.join(format!("callgrind.{case}.out"));
    let output_sha256 = stdout(
        Command::new("valgrind")
            .arg("--tool=callgrind")
            .arg("--zero-before=perfgate_start")
            .arg("--dump-before=perfgate_stop")
            .arg(format!("--callgrind-out-file={}", out.display()))
            .arg(std::env::current_exe()?)
            .args(["run", case]),
    )?;
    // The first dump is `<out>.1`: what ran between the two markers.
    let part = PathBuf::from(format!("{}.1", out.display()));
    let dump = std::fs::read_to_string(&part).unwrap_or_default();
    let instructions = receipt::parse_callgrind(&dump)
        .with_context(|| format!("no totals in {}", part.display()))?;
    let rustc = stdout(Command::new("rustc").arg("-vV"))?;
    let field = |name: &str| {
        rustc
            .lines()
            .find_map(|l| l.strip_prefix(name))
            .unwrap_or("unknown")
            .to_string()
    };
    Ok(Receipt {
        case: case.to_string(),
        instructions,
        allocations: receipt::parse_allocations(&dump),
        output_sha256,
        target: field("host: "),
        rustc: field("release: "),
        valgrind: stdout(Command::new("valgrind").arg("--version"))?,
    })
}

fn write(dir: &Path, receipt: &Receipt) -> Result<()> {
    std::fs::create_dir_all(dir)?;
    let json = serde_json::to_string_pretty(receipt)? + "\n";
    Ok(std::fs::write(
        dir.join(format!("{}.json", receipt.case)),
        json,
    )?)
}

fn read(dir: &Path, case: &str) -> Result<Receipt> {
    let path = dir.join(format!("{case}.json"));
    let json =
        std::fs::read_to_string(&path).with_context(|| format!("reading {}", path.display()))?;
    Ok(serde_json::from_str(&json)?)
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args.as_slice() {
        ["run", case] => println!("{}", sha256(case)?),
        [mode @ ("check" | "record"), out] => {
            // Every run leaves its receipts in `out`, so CI can upload them, pass or fail.
            let out = PathBuf::from(out);
            std::fs::create_dir_all(&out)?;
            let mut failed = false;
            for case in workload::CASES {
                let measured = measure(case, &out)?;
                write(&out, &measured)?;
                if *mode == "record" {
                    write(&committed_dir(), &measured)?;
                    println!(
                        "{case}: recorded {} instructions, {} allocations",
                        measured.instructions, measured.allocations
                    );
                    continue;
                }
                let (n, a) = (measured.instructions, measured.allocations);
                match read(&committed_dir(), case).map(|c| judge(&c, &measured)) {
                    Ok(Verdict::Pass) => println!("{case}: ok, {n} instructions, {a} allocations"),
                    Ok(Verdict::Improved(how)) => {
                        println!("::notice::{case}: {how}; refresh bench/receipts")
                    }
                    Ok(Verdict::Fail(why)) => {
                        failed = true;
                        println!("::error::{case}: {why}");
                    }
                    Err(e) => {
                        failed = true;
                        println!("::error::{case}: {e:#}");
                    }
                }
            }
            ensure!(
                !failed,
                "performance gate failed; see bench/receipts/README.md"
            );
        }
        _ => bail!("usage: perfgate run <case> | check <out-dir> | record <out-dir>"),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    // Output does not depend on the platform, so this holds on a laptop with no valgrind.
    #[test]
    fn every_case_still_produces_its_receipts_output() {
        for case in workload::CASES {
            let receipt = read(&committed_dir(), case).unwrap();
            assert_eq!(receipt.case, case);
            assert_eq!(sha256(case).unwrap(), receipt.output_sha256, "{case}");
        }
    }
}

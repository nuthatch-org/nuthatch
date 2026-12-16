//! E6: `scripts/release-fetch.sh` records our own fetches and `scripts/release-downloads.sh`
//! subtracts them from GitHub's counters. Both run against a fake `gh`.
#![cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::Command;

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn fake_command(dir: &std::path::Path, name: &str, body: &str) {
    let bin = dir.join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    let p = bin.join(name);
    std::fs::write(&p, format!("#!/bin/sh\n{body}\n")).unwrap();
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
}

fn run(script: &str, dir: &std::path::Path, args: &[&str]) -> std::process::Output {
    let path = format!(
        "{}:{}",
        dir.join("bin").display(),
        std::env::var("PATH").unwrap()
    );
    Command::new(root().join(script))
        .args(args)
        .env("PATH", path)
        .env("NUTHATCH_INTERNAL_LEDGER", dir.join("l.tsv"))
        .env("NUTHATCH_DOWNLOADS_DIR", dir.join("out"))
        .output()
        .unwrap()
}

fn clock(dir: &std::path::Path, epoch: u64, day: &str) {
    fake_command(
        dir,
        "date",
        &format!(
            "case \"$2\" in +%s) echo {epoch};; +%F) echo {day};; *) echo '{epoch} {day}';; esac"
        ),
    );
}

#[test]
fn overlapping_patterns_count_each_matching_tarball_once() {
    let d = tempfile::tempdir().unwrap();
    clock(d.path(), 1_797_120_000, "2026-12-13");
    fake_command(d.path(), "gh", "echo 15");
    let first = run("scripts/release-downloads.sh", d.path(), &[]);
    assert!(first.status.success());

    // Six tarballs and a checksum match. The exact pattern overlaps the glob.
    clock(d.path(), 1_797_120_001, "2026-12-13");
    fake_command(
        d.path(),
        "gh",
        "case \"$1 $2\" in
            'release view')
                printf '%s\\n' nuthatch-org/nuthatch nuthatch-a.tar.gz nuthatch-b.tar.gz \\
                    nuthatch-c.tar.gz nuthatch-d.tar.gz nuthatch-e.tar.gz nuthatch-f.tar.gz \\
                    nuthatch-a.tar.gz.sha256 nuthatch-events.wasm ;;
            'release download') exit 0 ;;
            *) exit 99 ;;
        esac",
    );
    let fetch = run(
        "scripts/release-fetch.sh",
        d.path(),
        &[
            "ci",
            "v1",
            "--pattern=*.tar.gz",
            "-p",
            "nuthatch-a.tar.gz",
            "-pnuthatch-a.tar.gz.sha256",
        ],
    );
    assert!(
        fetch.status.success(),
        "{}",
        String::from_utf8_lossy(&fetch.stderr)
    );
    assert!(String::from_utf8_lossy(&fetch.stderr).contains("release-fetch: role=ci"));
    let ledger = std::fs::read_to_string(d.path().join("l.tsv")).unwrap();
    assert_eq!(ledger.lines().count(), 7);

    clock(d.path(), 1_797_120_002, "2026-12-13");
    fake_command(d.path(), "gh", "echo 22");
    let out = run("scripts/release-downloads.sh", d.path(), &[]);
    assert!(out.status.success());
    assert_eq!(
        String::from_utf8(out.stdout).unwrap(),
        "2026-12-13\t7\t6\t1\n"
    );
}

#[test]
fn midnight_and_same_day_reports_use_the_snapshot_window() {
    let d = tempfile::tempdir().unwrap();
    // UTC snapshots at Dec 12 23:55, Dec 13 00:05, and Dec 13 00:10.
    let snapshot = |epoch: u64, day: &str, total: u64| {
        clock(d.path(), epoch, day);
        fake_command(d.path(), "gh", &format!("echo {total}"));
        let out = run("scripts/release-downloads.sh", d.path(), &[]);
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    };
    assert!(snapshot(1_797_119_700, "2026-12-12", 100).is_empty());
    let mut ledger = String::from(concat!(
        "2026-12-12\tci\tv1\t*.tar.gz\n",
        "1797120000\tci\tv1\tother.tar.gz\tnuthatch-org/nuthatch\n",
        "1797120000\tci\tv1\tnuthatch-x.tar.gz\tnuthatch-org/other\n",
    ));
    for timestamp in [
        1_797_119_699,
        1_797_119_700,
        1_797_119_999,
        1_797_120_000,
        1_797_120_001,
        1_797_120_002,
        1_797_120_299,
        1_797_120_300,
        1_797_120_301,
        1_797_120_599,
        1_797_120_600,
    ] {
        ledger += &format!("{timestamp}\tci\tv1\tnuthatch-x.tar.gz\tnuthatch-org/nuthatch\n");
    }
    std::fs::write(d.path().join("l.tsv"), ledger).unwrap();
    assert_eq!(
        snapshot(1_797_120_300, "2026-12-13", 106),
        "2026-12-13\t6\t6\t0\n"
    );
    assert_eq!(
        snapshot(1_797_120_600, "2026-12-13", 111),
        "2026-12-13\t5\t3\t2\n"
    );
}

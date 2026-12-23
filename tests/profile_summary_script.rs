//! #3429: `scripts/profile-summary.py`, which derives the top-three tables in
//! `docs/profiling-sync.md` from a folded CPU sample and a dhat profile.

use std::path::Path;
use std::process::Command;

fn summarise(mode: &str, input: &str) -> serde_json::Value {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("input");
    std::fs::write(&file, input).unwrap();
    let out = Command::new("python3")
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("scripts/profile-summary.py"))
        .arg(mode)
        .arg(file)
        .output()
        .expect("python3 must be on PATH");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).unwrap()
}

#[test]
fn parked_threads_and_disk_waits_are_not_cpu_time() {
    let folded = "\
t;nuthatch`nuthatch::decode::h0123456789abcdef;nuthatch`sha256 30
t;nuthatch`nuthatch::seal;nuthatch`zstd 10
t;libsystem_kernel.dylib`__psynch_cvwait 900
t;libsystem_kernel.dylib`kevent 500
t;nuthatch`nuthatch::commit;libsystem_kernel.dylib`__fcntl 70
t;nuthatch`nuthatch::bench::current_rss_kb;libsystem_kernel.dylib`__posix_spawn 200
";
    let got = summarise("cpu", folded);
    assert_eq!(got["samples_on_cpu"], 40);
    assert_eq!(got["samples_disk_wait"], 70);
    assert_eq!(got["samples_bench_rss_sampler"], 200);
    assert_eq!(got["top_self"][0]["function"], "sha256");
    assert_eq!(got["top_self"][0]["percent"], 75.0);
    assert_eq!(got["top_self"][0]["called_from"], "nuthatch::decode");
    assert_eq!(got["top_nuthatch"][0]["function"], "nuthatch::decode");
}

#[test]
fn an_allocation_is_charged_to_the_nearest_workspace_line() {
    // As dhat prints them: inlined symbols have no crate path, a dependency is a bare `src/`, and
    // the standard library's `core/src/` is not this workspace's.
    let profile = serde_json::json!({
        "ftbl": [
            "[root]",
            "0x1: alloc (dhat-0.3.3/src/lib.rs:1176:9)",
            "0x1: __rust_alloc (tmp.AbC123/src/main.rs:18:16)",
            "0x2: map_err<u8> (core/src/result.rs:968:27)",
            "0x2: reserve<u8> (src/rpc.rs:1:1)",
            "0x2: insert (serde_json-1.0.157/src/map.rs:138:18)",
            "0x3: to_json (decode/src/registry.rs:698:13)",
            "0x4: {async_fn#0}<nuthatch::rpc::Http> (tmp.AbC123/src/seal.rs:4:4)",
            "0x5: nuthatch_core::seal::seal_range_inner (???:0:0)",
        ],
        "pps": [
            {"tb": 600, "tbk": 3, "gb": 0, "fs": [1, 2, 3, 4, 5, 6, 7]},
            {"tb": 300, "tbk": 1, "gb": 0, "fs": [1, 2, 6]},
            {"tb": 60, "tbk": 9, "gb": 80, "fs": [1, 2, 7]},
            {"tb": 40, "tbk": 1, "gb": 0, "fs": [1, 2, 8]},
        ],
    });
    let got = summarise("heap", &profile.to_string());
    let top = &got["top_by_bytes"][0];
    assert_eq!(top["function"], "to_json");
    assert_eq!(top["at"], "decode/src/registry.rs:698");
    assert_eq!(top["calls"], "insert");
    assert_eq!(top["bytes"], 900);
    assert_eq!(top["percent"], 90.0);
    assert_eq!(got["top_by_blocks"][0]["at"], "src/seal.rs:4");
    assert_eq!(got["top_at_peak"][0]["function"], "{async_fn#0}");
    assert_eq!(
        got["top_by_bytes"][2]["function"],
        "nuthatch_core::seal::seal_range_inner"
    );
}

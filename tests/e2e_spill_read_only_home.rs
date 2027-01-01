//! SQL under a read-only `HOME` with a writable `TMPDIR`, through the real binary so the environment
//! is the process's own. Only Linux spills under the cache directory.

use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::{Command, Stdio};

fn chmod(path: &Path, mode: u32) {
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

#[test]
fn sql_runs_when_the_cache_dir_cannot_be_written() {
    let root = tempfile::tempdir().unwrap();
    let nest = root.path().join("nest");
    let tmp = root.path().join("tmp");
    let home = root.path().join("home");
    // The parent already exists, so it is the spill directory itself that gets refused.
    let existing = root.path().join("existing");
    let blocker = root.path().join("blocker");
    for dir in [&nest, &tmp, &home, &existing.join(".cache/nuthatch")] {
        std::fs::create_dir_all(dir).unwrap();
    }
    std::fs::write(&blocker, b"x").unwrap();
    std::fs::write(
        nest.join("nuthatch.toml"),
        "[nest]\nname = \"t\"\nchain = \"mainnet\"\nchain_id = 1\nrpc_urls = [\"http://127.0.0.1:1\"]\n",
    )
    .unwrap();
    drop(nuthatch::store::Store::open(&nest.join(nuthatch::config::DB_FILE)).unwrap());
    // Root ignores these two modes; the `blocker` case below refuses it too.
    chmod(&home, 0o500);
    chmod(&existing.join(".cache/nuthatch"), 0o500);

    let outputs: Vec<_> = [
        ("read-only HOME", &home, None),
        ("read-only spill parent", &existing, None),
        ("unwritable XDG_CACHE_HOME", &home, Some(&blocker)),
    ]
    .into_iter()
    .map(|(case, home, xdg)| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_nuthatch"));
        cmd.args(["sql", "SELECT 1 AS one", "--json", "--dir"])
            .arg(&nest)
            .env("HOME", home)
            .env("TMPDIR", &tmp)
            .env_remove("XDG_CACHE_HOME")
            .env_remove("NUTHATCH_ANALYTICS_TEMP_DIRECTORY")
            .stdin(Stdio::null());
        if let Some(xdg) = xdg {
            cmd.env("XDG_CACHE_HOME", xdg);
        }
        (case, cmd.output().expect("run nuthatch"))
    })
    .collect();

    chmod(&home, 0o700);
    chmod(&existing.join(".cache/nuthatch"), 0o700);
    for (case, out) in outputs {
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "{case}: {stderr}");
        assert_eq!(
            String::from_utf8_lossy(&out.stdout).trim(),
            r#"{"one":1}"#,
            "{case}: {stderr}"
        );
    }
}

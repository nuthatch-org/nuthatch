//! #3427: `scripts/pgo-build.sh` against stand-ins for cargo, rustc, llvm-profdata, curl and the
//! fixture chain. A PGO build that silently trained on nothing still builds, so most of this is
//! about refusing.

use std::path::Path;
use std::process::Command;

const HOST: &str = "stand-in-host";

fn exe(path: &Path, body: &str) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, format!("#!/usr/bin/env bash\n{body}\n")).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
}

struct Rig {
    dir: tempfile::TempDir,
}

impl Rig {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let bin = root.join("bin");
        exe(
            &bin.join("rustc"),
            &format!(
                r#"case "$1" in -vV) echo "host: {HOST}";; --print) echo "$RIG/sysroot";; esac"#
            ),
        );
        // The "built" binary logs its arguments and, when told where, writes a profile.
        exe(
            &bin.join("cargo"),
            &format!(
                r#"echo "cargo [$RUSTFLAGS] $*" >>"$RIG/log"
out="$CARGO_TARGET_DIR/{HOST}/dist"
mkdir -p "$out"
cat >"$out/nuthatch" <<'BIN'
#!/usr/bin/env bash
echo "nuthatch $*" >>"$RIG/log"
[ -z "${{FAIL_ON:-}}" ] || [[ "$*" != *"$FAIL_ON"* ]] || {{ echo "boom in training"; exit 1; }}
[ -n "${{NO_PROFILE:-}}" ] || echo counters >"${{LLVM_PROFILE_FILE/\%p/$$}}"
while [ $# -gt 0 ]; do
  [ "$1" != --keep ] || mkdir -p "$2"
  shift
done
BIN
chmod +x "$out/nuthatch""#
            ),
        );
        // The port answers once something has put `up` there.
        exe(&bin.join("curl"), r#"[ -e "$RIG/up" ]"#);
        exe(
            &bin.join("fixture-rpc"),
            r#"touch "$RIG/up"; exec sleep 30"#,
        );
        exe(
            &root.join(format!("sysroot/lib/rustlib/{HOST}/bin/llvm-profdata")),
            r#"echo "profdata $(($# - 3)) raw" >>"$RIG/log"; echo merged >"$3""#,
        );
        Rig { dir }
    }

    fn path(&self, rel: &str) -> std::path::PathBuf {
        self.dir.path().join(rel)
    }

    /// Success, and stdout then stderr.
    fn run(&self, args: &[&str], env: &[(&str, &str)]) -> (bool, String) {
        let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("scripts/pgo-build.sh");
        let path = format!(
            "{}:{}",
            self.path("bin").display(),
            std::env::var("PATH").unwrap()
        );
        let out = Command::new("bash")
            .arg(script)
            .args(args)
            .env("PATH", path)
            .env("RIG", self.dir.path())
            .env("PGO_DIR", self.path("pgo"))
            .env("FIXTURE_RPC", self.path("bin/fixture-rpc"))
            .env("RUSTFLAGS", "-Cmine")
            .env_remove("PGO_PROFILE")
            .envs(env.iter().copied())
            .output()
            .expect("bash must be on PATH");
        let text = [out.stdout, out.stderr].concat();
        (out.status.success(), String::from_utf8(text).unwrap())
    }

    fn log(&self) -> Vec<String> {
        std::fs::read_to_string(self.path("log"))
            .unwrap_or_default()
            .lines()
            .map(str::to_string)
            .collect()
    }

    fn builds(&self) -> Vec<String> {
        let mut log = self.log();
        log.retain(|l| l.starts_with("cargo "));
        log
    }
}

#[test]
fn it_instruments_trains_merges_then_rebuilds_with_the_profile() {
    let rig = Rig::new();
    let (ok, out) = rig.run(&["--features", "graph"], &[]);
    assert!(ok, "{out}");
    let log = rig.log();
    let builds = rig.builds();
    assert_eq!(builds.len(), 2, "{log:#?}");
    assert!(builds[0].contains("-Cmine -Cprofile-generate="), "{log:#?}");
    assert!(builds[1].contains("-Cmine -Cprofile-use="), "{log:#?}");
    for build in &builds {
        let flags = format!("--profile dist --target {HOST} --features graph");
        assert!(build.ends_with(&flags), "{build}");
    }
    assert_eq!(log.first(), Some(&builds[0]), "{log:#?}");
    assert_eq!(log.last(), Some(&builds[1]), "{log:#?}");
    // One profile a process: two backfills, the query bench and `sql`.
    assert_eq!(log[log.len() - 2], "profdata 4 raw", "{log:#?}");
    assert!(out.contains(&format!("{HOST}/dist/nuthatch")), "{out}");
}

#[test]
fn a_second_run_does_not_merge_the_first_runs_counters() {
    let rig = Rig::new();
    std::fs::create_dir_all(rig.path("pgo/raw")).unwrap();
    std::fs::write(rig.path("pgo/raw/stale.profraw"), "old").unwrap();
    let (ok, out) = rig.run(&[], &[]);
    assert!(ok, "{out}");
    assert!(rig.log().contains(&"profdata 4 raw".to_string()), "{out}");
}

#[test]
fn without_llvm_profdata_it_says_how_to_get_it_and_builds_nothing() {
    let rig = Rig::new();
    std::fs::remove_dir_all(rig.path("sysroot")).unwrap();
    let (ok, out) = rig.run(&[], &[]);
    assert!(!ok);
    assert!(
        out.contains("rustup component add llvm-tools-preview"),
        "{out}"
    );
    assert!(rig.builds().is_empty(), "{out}");
}

#[test]
fn a_failed_training_step_stops_before_the_optimised_build() {
    let rig = Rig::new();
    let (ok, out) = rig.run(&[], &[("FAIL_ON", "bench query")]);
    assert!(!ok);
    assert!(out.contains("boom in training"), "{out}");
    assert_eq!(rig.builds().len(), 1, "{out}");
}

#[test]
fn training_that_wrote_no_profile_is_refused() {
    let rig = Rig::new();
    let (ok, out) = rig.run(&[], &[("NO_PROFILE", "1")]);
    assert!(!ok);
    assert!(out.contains("wrote no .profraw"), "{out}");
    assert_eq!(rig.builds().len(), 1, "{out}");
}

fn refused_before_training(rig: &Rig, why: &str) {
    let (ok, out) = rig.run(&[], &[]);
    assert!(!ok);
    assert!(out.contains(why), "{out}");
    assert!(
        !rig.log().iter().any(|l| l.starts_with("nuthatch ")),
        "{out}"
    );
}

#[test]
fn a_port_something_else_already_answers_is_refused() {
    let rig = Rig::new();
    std::fs::write(rig.path("up"), "").unwrap();
    refused_before_training(&rig, "already answering");
}

#[test]
fn a_fixture_that_exits_is_reported_with_its_log() {
    let rig = Rig::new();
    exe(
        &rig.path("bin/fixture-rpc"),
        "echo address in use >&2; exit 1",
    );
    refused_before_training(&rig, "address in use");
}

//! #3221 - `deploy/audit/enable-from-mac.sh` keeps the keyed audit URL out of argv and unit files.
//! `ssh` is faked to run the remote half here, with the host's two directories moved under a tempdir.

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;

const UNITS: [&str; 4] = [
    "graph-allocations-nest-next",
    "graph-gns-nest-next",
    "nuthatch-dips",
    "data-services-nest",
];
const OLD: &str = "https://old.invalid/v2/OLD-DUMMY-KEY";
const NEW: &str = "https://audit.invalid/v2/NEW-DUMMY-KEY";

struct Box_ {
    root: tempfile::TempDir,
}

impl Box_ {
    fn new() -> Self {
        let b = Box_ {
            root: tempfile::tempdir().unwrap(),
        };
        let nest = b.path("nest");
        for d in ["units", "env", "fakes", "nest"] {
            std::fs::create_dir_all(b.path(d)).unwrap();
        }
        std::fs::write(nest.join("nuthatch.toml"), "[nest]\n").unwrap();
        for (i, u) in UNITS.iter().enumerate() {
            // The first unit was given the argument by an earlier run of the script.
            let old = if i == 0 {
                format!(" --audit-rpc {OLD} --audit-span 500")
            } else {
                String::new()
            };
            std::fs::write(
                b.unit(u),
                format!(
                    "[Service]\nExecStart={} dev --dir {} --listen 127.0.0.1:810{i}{old}\n",
                    env!("CARGO_BIN_EXE_nuthatch"),
                    nest.display()
                ),
            )
            .unwrap();
        }
        b.fake(
            "ssh",
            r#"shift; echo "$*" >> "$BOX/ssh-argv"
sed "s#/etc/systemd/system#$BOX/units#g; s#=/etc/nuthatch\$#=$BOX/env#" | sh -c "$*""#,
        );
        b.fake("systemctl", "exit 0");
        b.fake("sleep", "exit 0");
        b.fake(
            "curl",
            r#"[ -f "$BOX/down" ] && exit 22
case "$*" in */ready) echo '{"ready":true}';; *) echo 'nuthatch_audit_ranges_total 0';; esac"#,
        );
        b
    }
    fn path(&self, p: &str) -> PathBuf {
        self.root.path().join(p)
    }
    fn unit(&self, u: &str) -> PathBuf {
        self.path("units").join(format!("{u}.service"))
    }
    fn fake(&self, name: &str, body: &str) {
        let p = self.path("fakes").join(name);
        std::fs::write(&p, format!("#!/usr/bin/env bash\n{body}\n")).unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    fn enable(&self, url: &str) -> (bool, String) {
        let path = format!(
            "{}:{}",
            self.path("fakes").display(),
            std::env::var("PATH").unwrap()
        );
        let o = Command::new("bash")
            .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("deploy/audit/enable-from-mac.sh"))
            .env("PATH", path)
            .env("BOX", self.root.path())
            .env("AUDIT_RPC", url)
            .env_remove("AUDIT_SPAN")
            .output()
            .unwrap();
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&o.stdout),
            String::from_utf8_lossy(&o.stderr)
        );
        (o.status.success(), text)
    }
    fn files(&self, dir: &Path, out: &mut Vec<PathBuf>) {
        for e in std::fs::read_dir(dir).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                self.files(&p, out);
            } else {
                out.push(p);
            }
        }
    }
}

fn mode(p: &Path) -> u32 {
    std::fs::metadata(p).unwrap().permissions().mode() & 0o777
}

#[test]
fn the_url_lands_in_a_0600_env_file_and_nowhere_else() {
    let b = Box_::new();
    let (ok, text) = b.enable(NEW);
    assert!(ok, "{text}");
    assert!(!text.contains("DUMMY-KEY"), "{text}");
    let argv = std::fs::read_to_string(b.path("ssh-argv")).unwrap();
    assert!(!argv.contains("DUMMY-KEY"), "ssh argv: {argv}");
    let mut units = Vec::new();
    b.files(&b.path("units"), &mut units);
    for f in units {
        let body = std::fs::read_to_string(&f).unwrap();
        assert!(!body.contains("DUMMY-KEY"), "{}: {body}", f.display());
    }
    for u in UNITS {
        let env = b.path("env").join(format!("audit-{u}.env"));
        assert_eq!(mode(&env), 0o600, "{}", env.display());
        assert_eq!(
            std::fs::read_to_string(&env).unwrap(),
            format!("NUTHATCH_AUDIT_RPC={NEW}\n")
        );
        let dropin = b.path("units").join(format!("{u}.service.d/50-audit.conf"));
        assert_eq!(
            std::fs::read_to_string(dropin).unwrap(),
            format!("[Service]\nEnvironmentFile={}\n", env.display())
        );
    }
    let first = std::fs::read_to_string(b.unit(UNITS[0])).unwrap();
    assert!(!first.contains("--audit-rpc"), "{first}");
    assert!(first.contains("--audit-span 500"), "{first}");

    let (ok, text) = b.enable(NEW);
    assert!(ok, "{text}");
    assert_eq!(text.matches("already audited").count(), 4, "{text}");
}

#[test]
fn a_unit_that_does_not_come_back_is_restored() {
    let b = Box_::new();
    let before = std::fs::read_to_string(b.unit(UNITS[0])).unwrap();
    std::fs::write(b.path("down"), "").unwrap();
    let (ok, text) = b.enable(NEW);
    assert!(!ok, "{text}");
    assert!(text.contains("did not come back"), "{text}");
    assert_eq!(std::fs::read_to_string(b.unit(UNITS[0])).unwrap(), before);
    assert!(!b
        .path("env")
        .join(format!("audit-{}.env", UNITS[0]))
        .exists());
    assert!(!b
        .path("units")
        .join(format!("{}.service.d/50-audit.conf", UNITS[0]))
        .exists());
}

//! The example nest gallery (`examples/README.md`) stays runnable.
//!
//! No network and no node: each nest is copied to a temp dir and checked by the binary itself, the
//! same commands a reader would type. A nest that stops parsing, whose committed `schema.json` has
//! drifted from `nuthatch.toml`, or whose views no longer bind fails here, not on a stranger's laptop.

use std::path::{Path, PathBuf};
use std::process::Command;

const GALLERY: [&str; 3] = ["erc20-transfers", "uniswap-v3-swaps", "ens-registrations"];

fn example(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("examples")
        .join(name)
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let dest = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &dest);
        } else {
            std::fs::copy(entry.path(), dest).unwrap();
        }
    }
}

fn run(dir: &Path, args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_nuthatch"))
        .args(args)
        .arg("--dir")
        .arg(dir)
        .output()
        .unwrap()
}

#[test]
fn gallery_nests_load_regenerate_cleanly_and_their_views_bind() {
    for name in GALLERY {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join(name);
        copy_dir(&example(name), &dir);

        // Loads, and regenerating the derived artifacts reproduces what is committed.
        let out = run(&dir, &["schema"]);
        assert!(
            out.status.success(),
            "{name}: schema: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        for file in ["schema.json", "llms.txt", "AGENTS.md", "semantic.toml"] {
            let committed = std::fs::read_to_string(example(name).join(file)).unwrap();
            let fresh = std::fs::read_to_string(dir.join(file)).unwrap();
            assert_eq!(
                committed, fresh,
                "{name}/{file} is stale: run `nuthatch schema --dir examples/{name}`"
            );
        }

        // Every authored view binds against the schema.
        let out = run(&dir, &["check"]);
        let text = String::from_utf8_lossy(&out.stdout);
        assert!(out.status.success(), "{name}: check failed:\n{text}");
        assert!(
            text.contains("validate cleanly"),
            "{name}: views were not validated:\n{text}"
        );

        // The README keeps the parts a reader copies from.
        let readme = std::fs::read_to_string(example(name).join("README.md")).unwrap();
        for heading in ["## Run it", "## Expected first run"] {
            assert!(
                readme.contains(heading),
                "{name}/README.md lacks `{heading}`"
            );
        }
    }
}

#[test]
fn gallery_index_lists_every_nest() {
    let index = std::fs::read_to_string(example("README.md")).unwrap();
    for name in GALLERY {
        assert!(
            index.contains(&format!("]({name}/README.md)")),
            "examples/README.md omits {name}"
        );
    }
}

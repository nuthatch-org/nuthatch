//! The README quickstart is pasted as it stands, sometimes twice (#3393). Runs its own lines, up to
//! and including `init`, offline in a disposable HOME.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;

const ABI: &str = r#"[{"type":"event","name":"Transfer","anonymous":false,"inputs":[
    {"name":"src","type":"address","indexed":true},
    {"name":"dst","type":"address","indexed":true},
    {"name":"wad","type":"uint256","indexed":false}]}]"#;

fn quickstart() -> Vec<String> {
    let readme =
        std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("README.md")).unwrap();
    let section = readme.split_once("\n## Quickstart").expect("heading").1;
    let block = section.split_once("```sh\n").expect("block").1;
    let block = block.split_once("\n```").expect("end of block").0;
    block.lines().map(str::to_string).collect()
}

/// Everything under `root` except `skip`; `None` is a directory.
fn snapshot(root: &Path, skip: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut found = BTreeMap::new();
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path == skip {
                continue;
            }
            if path.is_dir() {
                dirs.push(path.clone());
                found.insert(path, None);
            } else {
                let bytes = std::fs::read(&path).unwrap();
                found.insert(path, Some(bytes));
            }
        }
    }
    found
}

/// One paste from `cwd`. No `set -e`: a terminal runs the next line whatever the last one did.
/// Returns where the terminal is left standing, and what it printed.
fn paste(script: &str, home: &Path, cwd: &Path) -> (PathBuf, String) {
    let bin = Path::new(env!("CARGO_BIN_EXE_nuthatch")).parent().unwrap();
    let out = Command::new("sh")
        .arg("-c")
        .arg(format!("exec 2>&1\n{script}\npwd -P"))
        .current_dir(cwd)
        .env_clear()
        .env("HOME", home)
        .env("PATH", format!("{}:/usr/bin:/bin", bin.display()))
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&out.stdout).into_owned();
    let end = PathBuf::from(text.lines().last().expect("pwd"));
    (end, text)
}

#[test]
fn pasting_the_quickstart_twice_keeps_to_its_own_directory() {
    let lines = quickstart();
    let first = lines
        .iter()
        .position(|l| l.starts_with("export PATH="))
        .expect("the PATH line")
        + 1;
    let init = lines
        .iter()
        .position(|l| l.starts_with("nuthatch init "))
        .expect("the init line");

    let fixtures = tempfile::tempdir().unwrap();
    let abi = fixtures.path().join("erc20.json");
    std::fs::write(&abi, ABI).unwrap();
    // The installer and the PATH export are left out; the flags added keep `init` off the network.
    let script = format!(
        "{} --abi '{}' --rpc http://127.0.0.1:1 --start-block 100",
        lines[first..=init].join("\n"),
        abi.display()
    );

    for same_terminal in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().canonicalize().unwrap();
        let nest = home.join("weth-nest");
        for name in ["sentinel", "AGENTS.md", ".gitignore"] {
            std::fs::write(home.join(name), "mine\n").unwrap();
        }
        let outside = snapshot(&home, &nest);

        let (end, log) = paste(&script, &home, &home);
        println!("--- same_terminal={same_terminal}, first paste\n{log}");
        for file in ["nuthatch.toml", "schema.json", "llms.txt", "abis/weth.json"] {
            assert!(nest.join(file).is_file(), "{file} not in the nest:\n{log}");
        }
        assert_eq!(snapshot(&home, &nest), outside, "wrote outside:\n{log}");
        if end != nest {
            for line in lines[init + 1..].iter() {
                assert!(line.contains("--dir weth-nest"), "misses the nest: {line}");
            }
        }

        let config = nest.join("nuthatch.toml");
        let mut edited = std::fs::read_to_string(&config).unwrap();
        edited.push_str("\n# edited by hand\n");
        std::fs::write(&config, edited).unwrap();
        let before = snapshot(&home, &home.join("nothing"));

        let cwd = if same_terminal { &end } else { &home };
        let (_, log) = paste(&script, &home, cwd);
        println!("--- same_terminal={same_terminal}, second paste\n{log}");
        assert_eq!(
            snapshot(&home, &home.join("nothing")),
            before,
            "the second paste changed something (same_terminal={same_terminal}):\n{log}"
        );
    }
}

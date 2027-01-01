// With --features blood-decode, build the Blood kernel as a static library and link it.
use std::{env, path::PathBuf, process::Command};

fn main() {
    println!("cargo:rerun-if-changed=../blood/src");
    println!("cargo:rerun-if-changed=../blood/package.blood");
    println!("cargo:rerun-if-env-changed=BLOOD");
    if env::var_os("CARGO_FEATURE_BLOOD_DECODE").is_none() {
        return;
    }
    let out = PathBuf::from(env::var("OUT_DIR").unwrap());
    let blood = env::var("BLOOD")
        .unwrap_or_else(|_| format!("{}/.blood/bin/blood", env::var("HOME").unwrap()));
    let status = Command::new(&blood)
        .current_dir("../blood")
        .args(["build", "decode", "--emit", "staticlib", "-o"])
        .arg(out.join("libblooddecode.a"))
        .status()
        .unwrap_or_else(|e| panic!("cannot run {blood}: {e} (install blood 0.0.22 or set BLOOD)"));
    assert!(status.success(), "blood build failed");
    println!("cargo:rustc-link-search=native={}", out.display());
    println!("cargo:rustc-link-lib=static=blooddecode");
}

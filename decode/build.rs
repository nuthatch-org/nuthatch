use std::{env, path::PathBuf, process::Command};

fn main() {
    println!("cargo:rerun-if-changed=kernels");
    if env::var_os("CARGO_FEATURE_BLOOD_KERNELS").is_none() {
        return;
    }
    let out = PathBuf::from(env::var_os("OUT_DIR").unwrap());
    let status = Command::new("blood")
        .current_dir("kernels")
        .args(["build", "--release", "--emit", "staticlib", "-o"])
        .arg(out.join("libfixed_hex.a"))
        .status()
        .expect("blood-kernels requires blood on PATH");
    assert!(status.success(), "Blood kernel compilation failed");
    println!("cargo:rustc-link-search=native={}", out.display());
    println!("cargo:rustc-link-lib=static=fixed_hex");
}

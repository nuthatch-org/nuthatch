//! `nuthatch doctor` ends with a one-click feedback line on stderr, except under `--json` or
//! `NUTHATCH_NO_FEEDBACK=1`. The probe target is a closed local port, so no network is touched.

use std::process::{Command, Output};

fn doctor(extra: &[&str], opt_out: Option<&str>) -> Output {
    let mut c = Command::new(env!("CARGO_BIN_EXE_nuthatch"));
    c.args(["doctor", "--rpc", "http://127.0.0.1:1"])
        .args(extra);
    c.env_remove("NUTHATCH_NO_FEEDBACK");
    if let Some(v) = opt_out {
        c.env("NUTHATCH_NO_FEEDBACK", v);
    }
    c.output().unwrap()
}

#[test]
fn ends_with_the_feedback_line() {
    let out = doctor(&[], None);
    let err = String::from_utf8_lossy(&out.stderr);
    let last = err.trim_end().lines().last().unwrap_or("");
    assert!(
        last.starts_with("Worked? Broke? Tell us in one click:"),
        "stderr was: {err}"
    );
    assert!(last.contains("issues/new?title="));
    assert!(!String::from_utf8_lossy(&out.stdout).contains("Worked?"));
}

#[test]
fn omitted_under_json_and_opt_out() {
    for out in [doctor(&["--json"], None), doctor(&[], Some("1"))] {
        assert!(!String::from_utf8_lossy(&out.stderr).contains("Worked?"));
        assert!(!String::from_utf8_lossy(&out.stdout).contains("Worked?"));
    }
}

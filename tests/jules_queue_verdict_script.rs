//! `scripts/jules-queue-verdict.sh`, the merge-queue `Jules approval` decision in pr-review.yml.
//!
//! A fork PR carries a neutral `Jules approval` (Jules does not review it). The queue used to read
//! neutral as failure and eject the PR every time; it now passes only on a maintainer's approving
//! review of the current head. Everything else still fails, and fails closed.

use std::path::{Path, PathBuf};
use std::process::Command;

const HEAD: &str = "1111111111111111111111111111111111111111";
const OLD: &str = "2222222222222222222222222222222222222222";
const AUTHOR: &str = "forker";

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn review(login: &str, state: &str, commit: &str, at: &str) -> serde_json::Value {
    serde_json::json!({
        "user": {"login": login, "type": "User"},
        "state": state,
        "commit_id": commit,
        "submitted_at": format!("2026-12-14T{at}Z"),
    })
}

/// Runs the script; `reviews`/`perms` are written as files when given. Returns (passed, stdout).
fn decide_raw(verdict: &str, reviews: Option<&str>, perms: Option<&str>) -> (bool, String) {
    let dir = tempfile::tempdir().unwrap();
    let mut cmd = Command::new("bash");
    cmd.arg(root().join("scripts/jules-queue-verdict.sh"))
        .args(["--verdict", verdict, "--head", HEAD, "--author", AUTHOR]);
    let write = |name: &str, body: &str| -> PathBuf {
        let p = dir.path().join(name);
        std::fs::write(&p, body).unwrap();
        p
    };
    if let Some(r) = reviews {
        cmd.arg("--reviews").arg(write("reviews.jsonl", r));
    }
    if let Some(p) = perms {
        cmd.arg("--permissions").arg(write("permissions.tsv", p));
    }
    let out = cmd.output().unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    let passed = out.status.success();
    assert_eq!(
        passed,
        stdout.starts_with("success: "),
        "exit status and printed decision disagree: {stdout}"
    );
    if !passed {
        assert!(
            stdout.starts_with("failure: "),
            "no decision line: {stdout:?}"
        );
    }
    (passed, stdout)
}

fn decide(verdict: &str, reviews: &[serde_json::Value], perms: &[(&str, &str)]) -> (bool, String) {
    let lines: String = reviews.iter().map(|r| format!("{r}\n")).collect();
    let perms: String = perms.iter().map(|(l, p)| format!("{l}\t{p}\n")).collect();
    decide_raw(verdict, Some(&lines), Some(&perms))
}

const MAINTAINER: (&str, &str) = ("pete", "write");

#[test]
fn success_passes_without_any_review_data() {
    let (ok, out) = decide_raw("success", None, None);
    assert!(ok, "{out}");
}

#[test]
fn failure_and_missing_fail_even_with_a_maintainer_approval() {
    let approved = [review("pete", "APPROVED", HEAD, "10:00:00")];
    for verdict in ["failure", "missing", "cancelled", "error"] {
        let (ok, out) = decide(verdict, &approved, &[MAINTAINER]);
        assert!(!ok, "{verdict} passed: {out}");
    }
}

#[test]
fn neutral_without_a_review_fails() {
    let (ok, out) = decide("neutral", &[], &[]);
    assert!(!ok, "{out}");
    assert!(out.contains("no maintainer has approved"), "{out}");
}

#[test]
fn neutral_with_a_maintainer_approval_of_the_current_head_passes() {
    for perm in ["admin", "maintain", "write"] {
        let (ok, out) = decide(
            "neutral",
            &[review("pete", "APPROVED", HEAD, "10:00:00")],
            &[("pete", perm)],
        );
        assert!(ok, "{perm}: {out}");
        assert!(out.contains("approved by pete"), "{out}");
    }
}

#[test]
fn neutral_with_an_approval_of_a_stale_head_fails() {
    let (ok, out) = decide(
        "neutral",
        &[review("pete", "APPROVED", OLD, "10:00:00")],
        &[MAINTAINER],
    );
    assert!(!ok, "{out}");
}

#[test]
fn neutral_with_an_approval_from_a_read_only_user_fails() {
    for perm in ["read", "triage", "none", "error"] {
        let (ok, out) = decide(
            "neutral",
            &[review("someone", "APPROVED", HEAD, "10:00:00")],
            &[("someone", perm)],
        );
        assert!(!ok, "{perm}: {out}");
    }
    // No permission recorded at all for the approver is not an approval either.
    let (ok, out) = decide(
        "neutral",
        &[review("someone", "APPROVED", HEAD, "10:00:00")],
        &[],
    );
    assert!(!ok, "{out}");
}

#[test]
fn neutral_with_an_approval_by_the_pr_author_fails() {
    for login in [AUTHOR, "Forker"] {
        let (ok, out) = decide(
            "neutral",
            &[review(login, "APPROVED", HEAD, "10:00:00")],
            &[(login, "write")],
        );
        assert!(!ok, "{login}: {out}");
    }
}

#[test]
fn a_later_changes_requested_or_dismissal_cancels_the_same_users_approval() {
    for later in ["CHANGES_REQUESTED", "DISMISSED"] {
        let (ok, out) = decide(
            "neutral",
            &[
                review("pete", "APPROVED", HEAD, "10:00:00"),
                review("pete", later, HEAD, "11:00:00"),
            ],
            &[MAINTAINER],
        );
        assert!(!ok, "{later}: {out}");
    }
    // A later plain comment does not.
    let (ok, out) = decide(
        "neutral",
        &[
            review("pete", "APPROVED", HEAD, "10:00:00"),
            review("pete", "COMMENTED", HEAD, "11:00:00"),
        ],
        &[MAINTAINER],
    );
    assert!(ok, "{out}");
}

#[test]
fn outstanding_changes_requested_from_a_writer_blocks_another_maintainers_approval() {
    let reviews = [
        review("alice", "CHANGES_REQUESTED", OLD, "09:00:00"),
        review("pete", "APPROVED", HEAD, "10:00:00"),
    ];
    let (ok, out) = decide("neutral", &reviews, &[MAINTAINER, ("alice", "admin")]);
    assert!(!ok, "{out}");
    assert!(out.contains("alice"), "{out}");
    // An unknown permission blocks too (fail closed); a read-only user's request does not.
    let (ok, out) = decide("neutral", &reviews, &[MAINTAINER, ("alice", "error")]);
    assert!(!ok, "{out}");
    let (ok, out) = decide("neutral", &reviews, &[MAINTAINER, ("alice", "read")]);
    assert!(ok, "{out}");
}

#[test]
fn malformed_input_fails_closed() {
    let good_perms = "pete\twrite\n";
    let good = format!("{}\n", review("pete", "APPROVED", HEAD, "10:00:00"));
    for (what, reviews, perms) in [
        ("not json", "this is not json".to_string(), good_perms),
        ("not an object", "[1]".to_string(), good_perms),
        (
            "no state",
            r#"{"user":{"login":"pete"},"commit_id":"1111111111111111111111111111111111111111"}"#
                .to_string(),
            good_perms,
        ),
        (
            "injected login",
            format!("{}\n", review("pete;rm -rf", "APPROVED", HEAD, "10:00:00")),
            good_perms,
        ),
        ("bad permissions line", good.clone(), "pete\twrite\tjunk\n"),
    ] {
        let (ok, out) = decide_raw("neutral", Some(&reviews), Some(perms));
        assert!(!ok, "{what} passed: {out}");
    }
    let (ok, out) = decide_raw("neutral", None, Some(good_perms));
    assert!(!ok, "missing reviews file passed: {out}");
    let (ok, out) = decide_raw("neutral", Some(&good), None);
    assert!(!ok, "missing permissions file passed: {out}");
    let (ok, out) = decide_raw("Neutral; true", Some(&good), Some(good_perms));
    assert!(!ok, "odd verdict passed: {out}");
    // Malformed head and author.
    let dir = tempfile::tempdir().unwrap();
    let r = dir.path().join("r");
    let p = dir.path().join("p");
    std::fs::write(&r, &good).unwrap();
    std::fs::write(&p, good_perms).unwrap();
    for (head, author) in [("HEAD", AUTHOR), (HEAD, "a b"), (HEAD, "")] {
        let out = run_args(
            &["--verdict", "neutral", "--head", head, "--author", author],
            &r,
            &p,
        );
        assert!(!out.0, "head {head:?} author {author:?} passed: {}", out.1);
    }
}

fn run_args(args: &[&str], reviews: &Path, perms: &Path) -> (bool, String) {
    let out = Command::new("bash")
        .arg(root().join("scripts/jules-queue-verdict.sh"))
        .args(args)
        .arg("--reviews")
        .arg(reviews)
        .arg("--permissions")
        .arg(perms)
        .output()
        .unwrap();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).into_owned(),
    )
}

#[test]
fn reviews_paged_as_arrays_read_the_same_as_json_lines() {
    let page = serde_json::json!([review("pete", "APPROVED", HEAD, "10:00:00")]).to_string();
    let (ok, out) = decide_raw(
        "neutral",
        Some(&format!("{page}\n[]\n")),
        Some("pete\twrite\n"),
    );
    assert!(ok, "{out}");
}

/// The workflow side: the queue job never checks out the merge-group (PR) code, only the default
/// branch, and only hands a neutral verdict to the script.
#[test]
fn the_queue_job_runs_the_script_from_the_default_branch_only() {
    let wf = std::fs::read_to_string(root().join(".github/workflows/pr-review.yml")).unwrap();
    let queue = wf.split("\n  queue:\n").nth(1).expect("queue job");
    assert!(queue.contains("bash scripts/jules-queue-verdict.sh --verdict neutral"));
    let checkout = queue
        .split("uses: actions/checkout@")
        .nth(1)
        .expect("queue checks out the script");
    let checkout = &checkout[..checkout.find("\n      - ").unwrap()];
    assert!(
        checkout.contains("ref: ${{ github.event.repository.default_branch }}"),
        "{checkout}"
    );
    assert!(
        checkout.contains("persist-credentials: false"),
        "{checkout}"
    );
    assert!(
        checkout.contains("if: steps.pr.outputs.verdict == 'neutral'"),
        "{checkout}"
    );
    assert_eq!(queue.matches("uses: actions/checkout@").count(), 1);
    assert!(!queue.contains("merge_group.head_sha }}\n          persist"));
}

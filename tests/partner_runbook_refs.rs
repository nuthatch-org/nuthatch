//! #3093 - the partner runbook says which test covers each command. A renamed or deleted test would
//! leave that claim pointing at nothing, so this walks every `path.rs::name` the page cites and checks
//! the file holds `fn name`, and that every whole-file citation and local link resolves.
//! A separate loopback test exercises the provisioning examples.

use std::path::PathBuf;

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn runbook() -> String {
    std::fs::read_to_string(repo_root().join("docs/partner-hosting-runbook.md"))
        .expect("docs/partner-hosting-runbook.md")
}

/// Backtick spans naming a Rust file, with the function after `::` when there is one.
fn citations(md: &str) -> Vec<(String, Option<String>)> {
    md.split('`')
        .skip(1)
        .step_by(2)
        .filter(|span| {
            let file = span.split("::").next().unwrap_or("");
            (file.starts_with("tests/") || file.starts_with("src/")) && file.ends_with(".rs")
        })
        .map(|span| match span.split_once("::") {
            Some((file, name)) => (file.to_string(), Some(name.to_string())),
            None => (span.to_string(), None),
        })
        .collect()
}

#[test]
fn every_cited_test_exists() {
    let md = runbook();
    let cited = citations(&md);
    assert!(cited.len() >= 20, "only {} citations found", cited.len());
    let review = citations(include_str!("../docs/security/shared-runtime.md"));
    assert!(review.len() >= 4, "missing FR8 review cases");
    for (file, name) in cited.into_iter().chain(review) {
        let path = repo_root().join(&file);
        let src =
            std::fs::read_to_string(&path).unwrap_or_else(|_| panic!("{file} does not exist"));
        if let Some(name) = name {
            assert!(
                src.contains(&format!("fn {name}(")),
                "{file} has no `fn {name}`, which the runbook cites"
            );
        }
    }
}

#[test]
fn local_links_resolve() {
    let md = runbook();
    for part in md.split("](").skip(1) {
        let target = part.split(')').next().unwrap();
        if target.starts_with("http") {
            continue;
        }
        let file = target.split('#').next().unwrap();
        assert!(
            repo_root().join("docs").join(file).exists(),
            "docs/{file} does not exist, linked from the runbook"
        );
    }
}

#[test]
fn it_does_not_claim_the_strict_isolation_review() {
    let md = runbook();
    assert!(md.contains("**Not claimed.**"));
    assert!(md.contains("FR8"));
}

/// Replay the two PUT examples over loopback, without executing shell text from the docs.
#[tokio::test]
async fn provision_before_the_first_mount_over_http() {
    use crate::e2e_runtime_lifecycle::{empty_runtime, test_jobs, OPEN};
    use nuthatch::runtime;
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let (mut handles, _tape, _intake) = empty_runtime(dir.path(), &"ab12".repeat(16)).await;
    handles.mount_ctx.isolation = nuthatch::isolation::Isolation::Strict;
    let routes = runtime::lifecycle_routes(
        Arc::new(tokio::sync::Mutex::new(handles)),
        test_jobs(),
        true,
        Some(OPEN.into()),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, routes).await.unwrap() });
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let md = runbook().replace("\\\n  ", " ");
    for path in ["/_admin/tenants/acme", "/_admin/runtime"] {
        let example = md
            .lines()
            .filter(|s| s.starts_with("curl -X PUT "))
            .find(|s| s.contains(&format!("http://127.0.0.1:8288{path}")))
            .unwrap_or_else(|| panic!("missing PUT {path}"));
        assert!(example.contains("Authorization: Bearer $NUTHATCH_ADMIN_TOKEN"));
        let body = example
            .split_once("-d '")
            .unwrap()
            .1
            .split_once('\'')
            .unwrap()
            .0;
        client
            .put(format!("{base}{path}"))
            .bearer_auth(OPEN)
            .header("Content-Type", "application/json")
            .body(body.to_owned())
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
    }
    let get = |path: &str| {
        client
            .get(format!("{base}/_admin/{path}"))
            .bearer_auth(OPEN)
    };
    let tenants: serde_json::Value = get("tenants").send().await.unwrap().json().await.unwrap();
    let acme = &tenants["tenants"][0];
    assert_eq!(acme["tenant"], "acme");
    assert_eq!(acme["mounts"], 0);
    assert_eq!(acme["share"]["weight"], 2);
    assert_eq!(acme["share"]["max_permits"], 1);
    assert_eq!(acme["share"]["max_response_mib"], 32);
    let settings: serde_json::Value = get("runtime").send().await.unwrap().json().await.unwrap();
    assert_eq!(settings["max_rss_mb"], 4096);
    assert_eq!(settings["sql_permits"], 6);
    server.abort();
}

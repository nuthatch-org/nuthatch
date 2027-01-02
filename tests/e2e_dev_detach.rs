//! `nuthatch dev --detach` and `nuthatch stop` (#2987), through the real binary against a JSON-RPC
//! stand-in: one non-interactive shell can start a nest, query it, and stop it.

mod common;

use std::path::Path;
use std::process::{Command, Stdio};

use serde_json::{json, Value};

use common::tape::*;

const TIP: u64 = 400;

fn hex(n: u64) -> String {
    format!("0x{n:x}")
}

fn parse(v: &Value) -> u64 {
    u64::from_str_radix(v.as_str().unwrap_or("0x0").trim_start_matches("0x"), 16).unwrap_or(0)
}

/// One Transfer per block, on Arbitrum One unless `chain_id` says otherwise.
fn answer(req: &Value, chain_id: u64, with_logs: bool) -> Value {
    let header = |n: u64| {
        json!({
            "number": hex(n),
            "hash": block_hash(n, 0),
            "parentHash": block_hash(n.saturating_sub(1), 0),
            "timestamp": hex(1_700_000_000 + n),
            "transactions": [],
        })
    };
    let result = match req["method"].as_str().unwrap_or_default() {
        "eth_chainId" => json!(hex(chain_id)),
        "eth_blockNumber" => json!(hex(TIP)),
        "eth_getBlockByNumber" => match req["params"][0].as_str() {
            Some("latest") => header(TIP),
            Some("finalized" | "safe") => header(TIP - 50),
            Some(_) => header(parse(&req["params"][0])),
            None => Value::Null,
        },
        "eth_getLogs" if !with_logs => json!([]),
        "eth_getLogs" => {
            let f = &req["params"][0];
            let (from, to) = (parse(&f["fromBlock"]), parse(&f["toBlock"]).min(TIP));
            Value::Array(
                (from..=to)
                    .map(|b| {
                        json!({
                            "address": USDC.to_lowercase(),
                            "topics": [TRANSFER_TOPIC0, format!("0x{:064x}", 1), format!("0x{:064x}", 2)],
                            "data": format!("0x{:064x}", b),
                            "blockNumber": hex(b),
                            "blockHash": block_hash(b, 0),
                            "transactionHash": format!("0x{:064x}", b),
                            "transactionIndex": "0x0",
                            "logIndex": "0x0",
                            "removed": false,
                        })
                    })
                    .collect(),
            )
        }
        _ => Value::Null,
    };
    json!({"jsonrpc": "2.0", "id": req["id"].clone(), "result": result})
}

fn serve_rpc(chain_id: u64) -> String {
    serve_rpc_with(chain_id, true)
}

/// A chain that answers every call but holds no log, so a nest over it never indexes a row.
fn serve_empty_rpc(chain_id: u64) -> String {
    serve_rpc_with(chain_id, false)
}

fn serve_rpc_with(chain_id: u64, with_logs: bool) -> String {
    serve_rpc_with_answer(move |req| answer(req, chain_id, with_logs))
}

fn serve_rpc_with_answer(respond: impl Fn(&Value) -> Value + Send + Sync + 'static) -> String {
    let respond = std::sync::Arc::new(respond);
    let app = axum::Router::new().fallback(move |axum::Json(req): axum::Json<Value>| {
        let respond = respond.clone();
        async move {
            axum::Json(match req.as_array() {
                Some(batch) => Value::Array(batch.iter().map(|r| respond(r)).collect()),
                None => respond(&req),
            })
        }
    });
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async move {
                let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                axum::serve(listener, app).await.unwrap();
            })
    });
    url
}

fn get_ready(listen: &str) -> Value {
    get_json(listen, "/ready")
}

fn get_json(listen: &str, path: &str) -> Value {
    use std::io::{Read, Write};
    let mut conn = std::net::TcpStream::connect(listen).unwrap();
    write!(
        conn,
        "GET {path} HTTP/1.0\r\nHost: {listen}\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut raw = String::new();
    conn.read_to_string(&mut raw).unwrap();
    serde_json::from_str(raw.split("\r\n\r\n").nth(1).unwrap()).unwrap()
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn nuthatch(state: &Path, args: &[&str]) -> (i32, String, String) {
    run_bin(Path::new(env!("CARGO_BIN_EXE_nuthatch")), state, args)
}

fn run_bin(bin: &Path, state: &Path, args: &[&str]) -> (i32, String, String) {
    let out = Command::new(bin)
        .args(args)
        .env("XDG_STATE_HOME", state)
        .stdin(Stdio::null())
        .output()
        .expect("run nuthatch");
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

/// Gone, or a zombie its new parent has yet to reap.
fn has_exited(pid: u64) -> bool {
    let out = Command::new("ps")
        .args(["-o", "stat=", "-p", &pid.to_string()])
        .output()
        .expect("ps");
    let stat = String::from_utf8_lossy(&out.stdout);
    stat.trim().is_empty() || stat.trim().starts_with('Z')
}

/// Stops a detached `dev` the test leaves behind when an assertion fails before `stop` does.
struct Reap(u64);

impl Drop for Reap {
    fn drop(&mut self) {
        // SAFETY: a plain signal to the pid this test started.
        unsafe { libc::kill(self.0 as libc::pid_t, libc::SIGTERM) };
    }
}

fn files_in(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

#[test]
fn foreground_dev_recovers_a_tip_log_from_an_initially_empty_answer() {
    use alloy_primitives::{hex as alloy_hex, Bloom, BloomInput};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    let mut bloom = Bloom::default();
    for value in [USDC, TRANSFER_TOPIC0] {
        bloom.accrue(BloomInput::Raw(&alloy_hex::decode(value).unwrap()));
    }
    let bloom = alloy_hex::encode_prefixed(bloom.as_slice());
    let tip_asks = Arc::new(AtomicUsize::new(0));
    let asks = tip_asks.clone();
    let rpc = serve_rpc_with_answer(move |req| {
        let mut reply = answer(req, 42_161, true);
        let method = req["method"].as_str();
        if method == Some("eth_getBlockByNumber") && reply["result"]["number"] == hex(TIP) {
            reply["result"]["logsBloom"] = json!(bloom);
        }
        if method == Some("eth_getLogs") && parse(&req["params"][0]["toBlock"]) == TIP {
            assert_eq!(parse(&req["params"][0]["fromBlock"]), TIP);
            if asks.fetch_add(1, Ordering::Relaxed) == 0 {
                reply["result"] = json!([]);
            }
        }
        reply
    });

    let nest = tempfile::tempdir().unwrap();
    scaffold_nest(nest.path(), "usdc", USDC);
    let config = nest.path().join("nuthatch.toml");
    let toml = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        config,
        toml.replace("start_block = 1", &format!("start_block = {TIP}")),
    )
    .unwrap();
    let listen = format!("127.0.0.1:{}", free_port());
    let mut child = Command::new(env!("CARGO_BIN_EXE_nuthatch"))
        .args([
            "dev",
            "--dir",
            nest.path().to_str().unwrap(),
            "--rpc",
            &rpc,
            "--listen",
            &listen,
            "--no-admin",
        ])
        .env_remove("NUTHATCH_DETACHED_CHILD")
        .stdin(Stdio::null())
        .spawn()
        .unwrap();
    let reap = Reap(u64::from(child.id()));

    let deadline = Instant::now() + Duration::from_secs(10);
    let ready = loop {
        assert!(child.try_wait().unwrap().is_none(), "dev exited early");
        if std::net::TcpStream::connect(&listen).is_ok() {
            let ready = get_ready(&listen);
            if ready["last_block"] == TIP {
                break ready;
            }
        }
        assert!(Instant::now() < deadline, "dev did not commit the tip");
        std::thread::sleep(Duration::from_millis(25));
    };
    drop(reap);
    child.wait().unwrap();
    assert_eq!(
        tip_asks.load(Ordering::Relaxed),
        2,
        "the tip must be re-asked"
    );
    assert_eq!(
        ready["first_block_indexed"], TIP,
        "the recovered log must be stored"
    );
}

#[test]
fn detach_returns_serving_then_sql_answers_and_stop_ends_it() {
    let rpc = serve_rpc(42_161);
    let nest = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    scaffold_nest(nest.path(), "usdc", USDC);
    let port = free_port();
    let listen = format!("127.0.0.1:{port}");
    let dir = nest.path().to_str().unwrap();

    let (code, stdout, stderr) = nuthatch(
        state.path(),
        &[
            "dev",
            "--detach",
            "--json",
            "--dir",
            dir,
            "--rpc",
            &rpc,
            "--listen",
            &listen,
            "--no-admin",
            "--backfill",
            "300",
        ],
    );
    assert_eq!(code, 0, "{stdout}{stderr}");
    let started: Value = serde_json::from_str(stdout.trim()).expect("one JSON object");
    let pid = started["pid"].as_u64().expect("a pid");
    let reap = Reap(pid);
    assert_eq!(started["url"], format!("http://{listen}"));
    let log = Path::new(started["log"].as_str().unwrap()).to_path_buf();
    assert!(
        log.starts_with(state.path()),
        "the log is outside the nest: {log:?}"
    );
    assert!(log.exists());
    assert!(started["stop"]
        .as_str()
        .unwrap()
        .starts_with("nuthatch stop --dir "));

    // It answers as soon as `--detach` returns, through the running instance.
    let url = format!("http://{listen}");
    let (code, stdout, stderr) = nuthatch(
        state.path(),
        &[
            "sql",
            "SELECT count(*) AS n FROM usdc__transfer",
            "--json",
            "--dir",
            dir,
            "--url",
            &url,
        ],
    );
    assert_eq!(code, 0, "{stderr}");
    let row: Value = serde_json::from_str(stdout.lines().next().unwrap()).unwrap();
    assert!(row["n"].as_u64().is_some(), "{row}");

    // A second start is refused while the first runs.
    let (code, _, stderr) = nuthatch(
        state.path(),
        &[
            "dev", "--detach", "--dir", dir, "--rpc", &rpc, "--listen", &listen,
        ],
    );
    assert_ne!(code, 0);
    assert!(stderr.contains("already running"), "{stderr}");

    let (code, stdout, stderr) = nuthatch(state.path(), &["stop", "--dir", dir, "--json"]);
    assert_eq!(code, 0, "{stderr}");
    let stopped: Value = serde_json::from_str(stdout.trim()).unwrap();
    assert_eq!(stopped["stopped"], pid);
    std::mem::forget(reap);
    assert!(has_exited(pid), "pid {pid} still runs");

    let (code, _, stderr) = nuthatch(state.path(), &["stop", "--dir", dir, "--json"]);
    assert_eq!(code, 4, "{stderr}");
    let v: Value = serde_json::from_str(stderr.trim()).unwrap();
    assert_eq!(v["error"]["code"], "nest_not_running");

    // Nothing of the detached run is left in the nest beside what `dev` itself writes.
    let names = files_in(nest.path());
    assert!(!names.iter().any(|n| n.starts_with("dev.")), "{names:?}");
}

#[test]
fn a_dev_that_fails_to_start_fails_the_detach_with_its_log() {
    // An endpoint on the wrong chain is refused before anything is served.
    let rpc = serve_rpc(1);
    let nest = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    scaffold_nest(nest.path(), "usdc", USDC);
    let listen = format!("127.0.0.1:{}", free_port());
    let (code, stdout, stderr) = nuthatch(
        state.path(),
        &[
            "dev",
            "--detach",
            "--dir",
            nest.path().to_str().unwrap(),
            "--rpc",
            &rpc,
            "--listen",
            &listen,
            "--no-admin",
        ],
    );
    assert_ne!(code, 0, "{stdout}");
    assert!(stderr.contains("exited"), "{stderr}");
    assert!(
        stderr.contains("is on chain 1"),
        "the log's end is shown: {stderr}"
    );
}

#[test]
fn a_taken_port_is_port_in_use_not_a_false_success() {
    let rpc = serve_rpc(42_161);
    let nest = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    scaffold_nest(nest.path(), "usdc", USDC);
    let holder = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let listen = holder.local_addr().unwrap().to_string();
    let dir = nest.path().to_str().unwrap();
    let (code, stdout, stderr) = nuthatch(
        state.path(),
        &[
            "dev",
            "--detach",
            "--json",
            "--dir",
            dir,
            "--rpc",
            &rpc,
            "--listen",
            &listen,
            "--no-admin",
        ],
    );
    assert_eq!(code, 10, "{stdout}{stderr}");
    let v: Value = serde_json::from_str(stderr.trim()).unwrap();
    assert_eq!(v["error"]["code"], "port_in_use");
    // Nothing was recorded, so `stop` has no nest to report.
    let (code, _, stderr) = nuthatch(state.path(), &["stop", "--dir", dir, "--json"]);
    assert_eq!(code, 4, "{stderr}");
}

/// The foreground form (what a backgrounded `&` runs) must refuse a taken port before it creates the
/// store: an empty `nuthatch.redb` left behind is read by `nuthatch sql` as a real nest (#3145).
#[test]
fn a_taken_port_leaves_no_store_behind() {
    let rpc = serve_rpc(42_161);
    let nest = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    scaffold_nest(nest.path(), "usdc", USDC);
    let holder = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let listen = holder.local_addr().unwrap().to_string();
    let (code, stdout, stderr) = nuthatch(
        state.path(),
        &[
            "dev",
            "--dir",
            nest.path().to_str().unwrap(),
            "--rpc",
            &rpc,
            "--listen",
            &listen,
            "--no-admin",
        ],
    );
    assert_eq!(code, 10, "{stdout}{stderr}");
    assert!(stderr.contains("Address already in use"), "{stderr}");
    assert!(
        !nest.path().join("nuthatch.redb").exists(),
        "a failed dev left a store: {:?}",
        files_in(nest.path())
    );
}

#[test]
fn detach_without_a_nest_is_no_nest() {
    let empty = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    let (code, _, stderr) = nuthatch(
        state.path(),
        &[
            "dev",
            "--detach",
            "--json",
            "--dir",
            empty.path().to_str().unwrap(),
        ],
    );
    assert_eq!(code, 3, "{stderr}");
}

/// A binary installed under another name is still recognised as the running `dev`: a second start
/// is refused rather than truncating the live log, and `stop` stops it.
#[test]
fn a_renamed_binary_is_still_known_by_its_executable() {
    let rpc = serve_rpc(42_161);
    let nest = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    let bins = tempfile::tempdir().unwrap();
    let renamed = bins.path().join("nh-renamed");
    std::fs::copy(env!("CARGO_BIN_EXE_nuthatch"), &renamed).unwrap();
    scaffold_nest(nest.path(), "usdc", USDC);
    let listen = format!("127.0.0.1:{}", free_port());
    let dir = nest.path().to_str().unwrap();
    let args = [
        "dev",
        "--detach",
        "--json",
        "--dir",
        dir,
        "--rpc",
        &rpc,
        "--listen",
        &listen,
        "--no-admin",
    ];

    let (code, stdout, stderr) = run_bin(&renamed, state.path(), &args);
    assert_eq!(code, 0, "{stdout}{stderr}");
    let started: Value = serde_json::from_str(stdout.trim()).unwrap();
    let reap = Reap(started["pid"].as_u64().unwrap());

    let (code, _, stderr) = run_bin(&renamed, state.path(), &args);
    assert_ne!(code, 0);
    assert!(stderr.contains("already running"), "{stderr}");

    let (code, _, stderr) = run_bin(&renamed, state.path(), &["stop", "--dir", dir]);
    assert_eq!(code, 0, "{stderr}");
    std::mem::forget(reap);
}

/// #3022: `dev --detach --wait-rows` returns once a row is indexed, so the `sql` straight after it
/// counts more than zero, and `/ready` says why with `has_rows` and `first_block_indexed`.
#[test]
fn wait_rows_returns_once_a_row_is_indexed() {
    let rpc = serve_rpc(42_161);
    let nest = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    scaffold_nest(nest.path(), "usdc", USDC);
    let listen = format!("127.0.0.1:{}", free_port());
    let dir = nest.path().to_str().unwrap();
    let (code, stdout, stderr) = nuthatch(
        state.path(),
        &[
            "dev",
            "--detach",
            "--wait-rows",
            "--wait-timeout",
            "120",
            "--json",
            "--dir",
            dir,
            "--rpc",
            &rpc,
            "--listen",
            &listen,
            "--no-admin",
            "--backfill",
            "300",
        ],
    );
    assert_eq!(code, 0, "{stdout}{stderr}");
    let started: Value = serde_json::from_str(stdout.trim()).unwrap();
    let _reap = Reap(started["pid"].as_u64().unwrap());
    assert_eq!(started["has_rows"], true, "{started}");

    let url = format!("http://{listen}");
    let (code, stdout, stderr) = nuthatch(
        state.path(),
        &[
            "sql",
            "SELECT count(*) AS n FROM usdc__transfer",
            "--json",
            "--dir",
            dir,
            "--url",
            &url,
        ],
    );
    assert_eq!(code, 0, "{stderr}");
    let row: Value = serde_json::from_str(stdout.lines().next().unwrap()).unwrap();
    let n = row["n"]
        .as_u64()
        .or_else(|| row["n"].as_str().and_then(|s| s.parse().ok()))
        .expect("a count");
    assert!(n > 0, "{row}");

    let ready = get_ready(&listen);
    assert_eq!(ready["has_rows"], true, "{ready}");
    assert!(
        ready["first_block_indexed"].is_u64() || ready["sealed_through"].as_u64() > Some(0),
        "{ready}"
    );
    // #3262: a `--backfill 300` window says it is a window, and where it starts, on both surfaces.
    let sql = get_json(
        &listen,
        "/sql?q=SELECT%20count(*)%20AS%20n%20FROM%20usdc__transfer",
    );
    for (surface, body) in [("/ready", &ready), ("/sql provenance", &sql["provenance"])] {
        assert_eq!(body["history_from_deployment"], false, "{surface}: {body}");
        assert!(body["first_indexed"].is_u64(), "{surface}: {body}");
    }
    assert_eq!(ready["first_indexed"], sql["provenance"]["first_indexed"]);
    assert_eq!(ready["ready"], true, "ready keeps its meaning: {ready}");

    let (code, _, stderr) = nuthatch(state.path(), &["stop", "--dir", dir]);
    assert_eq!(code, 0, "{stderr}");

    // A start with no --wait-rows over the store that now holds rows reads `/ready` once and reports
    // what it found, rather than a state nobody checked.
    let listen = format!("127.0.0.1:{}", free_port());
    let (code, stdout, stderr) = nuthatch(
        state.path(),
        &[
            "dev",
            "--detach",
            "--json",
            "--dir",
            dir,
            "--rpc",
            &rpc,
            "--listen",
            &listen,
            "--no-admin",
        ],
    );
    assert_eq!(code, 0, "{stdout}{stderr}");
    let again: Value = serde_json::from_str(stdout.trim()).unwrap();
    let _reap = Reap(again["pid"].as_u64().unwrap());
    assert_eq!(again["has_rows"], true, "{again}");
    let (code, _, stderr) = nuthatch(state.path(), &["stop", "--dir", dir]);
    assert_eq!(code, 0, "{stderr}");
}

/// `dev --detach --wait-rows` over the last 300 blocks, printing for a person rather than as JSON.
fn detach_as_typed(state: &Path, dir: &str, rpc: &str, wait: &str) -> (i32, String, String) {
    let listen = format!("127.0.0.1:{}", free_port());
    let mut args = vec!["dev", "--detach", "--wait-rows", "--wait-timeout", wait];
    args.extend(["--backfill", "300", "--no-admin", "--dir", dir]);
    args.extend(["--rpc", rpc, "--listen", &listen]);
    nuthatch(state, &args)
}

/// The first thing a stranger does after `dev` is ask for rows, and a table name is what they lack.
/// The line is pasted into a shell as printed, so its quoting, `--dir` and `--url` are tested too.
#[test]
fn the_query_dev_prints_returns_rows_when_pasted() {
    let home = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    let nest = home.path().join("my nest");
    std::fs::create_dir(&nest).unwrap();
    scaffold_nest(&nest, "usdc", USDC);
    let dir = nest.to_str().unwrap();
    let (code, stdout, stderr) = detach_as_typed(state.path(), dir, &serve_rpc(42_161), "120");
    assert_eq!(code, 0, "{stdout}{stderr}");
    let query = stdout.lines().find_map(|l| l.strip_prefix("  query: "));

    let bin = Path::new(env!("CARGO_BIN_EXE_nuthatch")).parent().unwrap();
    let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
    let out = Command::new("sh")
        .args(["-c", query.unwrap_or("echo no query line")])
        .env("PATH", path)
        .output()
        .expect("sh");
    let (stopped, _, why) = nuthatch(state.path(), &["stop", "--dir", dir]);
    assert_eq!(stopped, 0, "{why}");
    let rows = String::from_utf8_lossy(&out.stdout);
    let header = rows.lines().next().unwrap_or_default();
    for column in ["block_number", "from", "to", "value"] {
        assert!(header.contains(column), "{column}: {stdout}{rows}{out:?}");
    }
    assert!(
        rows.contains(" rows)") && !rows.contains("(0 rows)"),
        "{rows}"
    );
}

/// A contract with no event in the window looked like a hang for the whole `--wait-timeout`. It is
/// said once, while still waiting; the exit and the running nest are as before.
#[test]
fn a_quiet_window_is_named_while_wait_rows_waits() {
    let nest = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    scaffold_nest(nest.path(), "usdc", USDC);
    // As the notice prints it: a temporary directory is a symlink on macOS.
    let dir = nest.path().canonicalize().unwrap();
    let dir = dir.to_str().unwrap();
    let (code, stdout, stderr) = detach_as_typed(state.path(), dir, &serve_empty_rpc(42_161), "4");
    let (stopped, _, why) = nuthatch(state.path(), &["stop", "--dir", dir]);
    assert_eq!((code, stopped), (11, 0), "{stdout}{stderr}{why}");
    assert_eq!(stderr.matches("no rows yet").count(), 1, "{stderr}");
    let remedy = format!("`nuthatch stop --dir {dir}`, remove {dir}/nuthatch.redb and ");
    assert!(stderr.contains(&remedy), "{remedy}: {stderr}");
    let notice = stderr.find("the last 301 blocks hold no event");
    assert!(
        notice.is_some() && notice < stderr.find("Error:"),
        "{stderr}"
    );
    assert!(!stdout.contains("query:"), "no row, no query: {stdout}");
}

/// A nest that never indexes a row ends the wait with `rows_timeout`, and keeps running.
#[test]
fn wait_rows_times_out_with_its_own_code_and_leaves_the_nest_running() {
    // The stand-in answers the chain but holds no log, so nothing can ever index.
    let rpc = serve_empty_rpc(42_161);
    let nest = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    scaffold_nest(nest.path(), "usdc", USDC);
    let listen = format!("127.0.0.1:{}", free_port());
    let dir = nest.path().to_str().unwrap();
    let (code, stdout, stderr) = nuthatch(
        state.path(),
        &[
            "dev",
            "--detach",
            "--wait-rows",
            "--wait-timeout",
            "0",
            "--json",
            "--dir",
            dir,
            "--rpc",
            &rpc,
            "--listen",
            &listen,
            "--no-admin",
            "--backfill",
            "300",
        ],
    );
    assert_eq!(code, 11, "{stdout}{stderr}");
    let v: Value = serde_json::from_str(stderr.trim()).unwrap();
    assert_eq!(v["error"]["code"], "rows_timeout");
    let ready = get_ready(&listen);
    assert_eq!(ready["has_rows"], false, "{ready}");
    assert!(ready["first_block_indexed"].is_null(), "{ready}");
    let (code, _, stderr) = nuthatch(state.path(), &["stop", "--dir", dir]);
    assert_eq!(code, 0, "the nest was left running: {stderr}");
}

/// An added event whose backfill was interrupted leaves its table short, so `sql`, `diff` and
/// `publish sync` refuse until a restarted `dev` finishes it.
#[test]
fn readers_refuse_an_interrupted_event_backfill() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    const APPROVAL: &str = "0x8c5be1e5ebec7d5bd14f71427d1e84f3dd0314c0f7b2291e5b200ac8c7c3b925";
    let broken = Arc::new(AtomicBool::new(false));
    let fault = broken.clone();
    let rpc = serve_rpc_with_answer(move |req| {
        let mut reply = answer(req, 42_161, true);
        if req["method"] != "eth_getLogs" {
            return reply;
        }
        let topics = req["params"][0]["topics"][0].to_string().to_lowercase();
        let mut logs = reply["result"].as_array().unwrap().clone();
        if topics.contains(APPROVAL) {
            if fault.load(Ordering::SeqCst) {
                return json!({"jsonrpc": "2.0", "id": req["id"].clone(),
                              "error": {"code": -32602, "message": "interrupted replay"}});
            }
            let approvals: Vec<Value> = logs
                .iter()
                .cloned()
                .map(|mut log| {
                    log["topics"][0] = json!(APPROVAL);
                    log["logIndex"] = json!("0x1");
                    log
                })
                .collect();
            if topics.contains(TRANSFER_TOPIC0) {
                logs.extend(approvals);
            } else {
                logs = approvals;
            }
        }
        reply["result"] = Value::Array(logs);
        reply
    });

    let nest = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    let mirror = tempfile::tempdir().unwrap();
    let dir = nest.path().to_str().unwrap();
    scaffold_nest(nest.path(), "usdc", USDC);
    // The vendored ABI declares `Transfer` alone.
    let abi = nest.path().join("abis/erc20.json");
    let transfer = std::fs::read_to_string(&abi).unwrap();
    let mut events: Vec<Value> = serde_json::from_str(&transfer).unwrap();
    let mut approval = events
        .iter()
        .find(|e| e["name"] == "Transfer")
        .unwrap()
        .clone();
    approval["name"] = json!("Approval");
    events.push(approval);
    std::fs::write(&abi, serde_json::to_string(&events).unwrap()).unwrap();
    let listen = format!("127.0.0.1:{}", free_port());
    let dev = [
        "dev",
        "--dir",
        dir,
        "--rpc",
        &rpc,
        "--listen",
        &listen,
        "--no-admin",
    ];
    let index = || {
        let mut args = dev.to_vec();
        args.extend(["--detach", "--wait-rows", "--json"]);
        let (code, stdout, stderr) = nuthatch(state.path(), &args);
        assert_eq!(code, 0, "{stdout}{stderr}");
        let started: Value = serde_json::from_str(stdout.trim()).unwrap();
        let reap = Reap(started["pid"].as_u64().unwrap());
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while get_ready(&listen)["last_block"] != TIP {
            assert!(
                std::time::Instant::now() < deadline,
                "dev did not reach the tip"
            );
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
        let (code, stdout, stderr) = nuthatch(state.path(), &["stop", "--dir", dir]);
        assert_eq!(code, 0, "{stdout}{stderr}");
        drop(reap);
    };
    index();

    let config = nest.path().join("nuthatch.toml");
    let toml = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, toml.replace("events = [\"Transfer\"]\n", "")).unwrap();
    broken.store(true, Ordering::SeqCst);
    let mut child = Command::new(env!("CARGO_BIN_EXE_nuthatch"))
        .args(dev)
        .env("XDG_STATE_HOME", state.path())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let reap = Reap(u64::from(child.id()));
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "dev did not give up on the failed backfill"
        );
        std::thread::sleep(std::time::Duration::from_millis(25));
    };
    drop(reap);
    assert!(!status.success(), "the backfill was not interrupted");
    force_seal_through(nest.path(), TIP - 100);

    let count = "SELECT count(*) AS n FROM usdc__approval";
    let block = TIP.to_string();
    let target = mirror.path().to_str().unwrap();
    let readers: [&[&str]; 3] = [
        &["sql", count, "--dir", dir, "--json"],
        &["diff", "--block", &block, "--dir", dir],
        &["publish", "sync", "--dir", dir, "--target", target],
    ];
    for args in readers {
        let (code, stdout, stderr) = nuthatch(state.path(), args);
        assert_ne!(code, 0, "{args:?}: {stdout}{stderr}");
        assert!(stderr.contains("has not finished"), "{args:?}: {stderr}");
        assert_eq!(stdout, "", "{args:?}");
    }
    assert!(files_in(mirror.path()).is_empty(), "nothing is published");

    broken.store(false, Ordering::SeqCst);
    index();
    for args in readers {
        let (code, stdout, stderr) = nuthatch(state.path(), args);
        assert_eq!(code, 0, "{args:?}: {stdout}{stderr}");
        if args[0] == "sql" {
            assert_eq!(stdout.trim(), format!("{{\"n\":{TIP}}}"), "{stderr}");
        }
        if args[0] == "diff" {
            assert!(stdout.to_lowercase().contains("approval"), "{stdout}");
        }
    }
    assert!(!files_in(mirror.path()).is_empty());
}

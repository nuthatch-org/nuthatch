//! The "Worked? Broke?" line after `init` and `dev` (after `doctor`, #3364): on stderr, once, never
//! under `--json` or `NUTHATCH_NO_FEEDBACK=1`, stdout untouched. Offline: a JSON-RPC stand-in on
//! loopback, `init` with `--abi`/`--chain`/`--start-block`.

mod common;

use std::path::Path;
use std::process::{Command, Stdio};

use serde_json::{json, Value};

use common::tape::*;

const TIP: u64 = 400;
const MARK: &str = "Worked? Broke? Tell us in one click:";
const WETH: &str = "0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2";
const ERC20: &str = r#"[{"type":"event","name":"Transfer","anonymous":false,"inputs":[
    {"name":"from","type":"address","indexed":true},
    {"name":"to","type":"address","indexed":true},
    {"name":"value","type":"uint256","indexed":false}]}]"#;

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

fn serve_rpc_with(chain_id: u64, with_logs: bool) -> String {
    async fn handler(
        axum::extract::State((chain_id, with_logs)): axum::extract::State<(u64, bool)>,
        axum::Json(req): axum::Json<Value>,
    ) -> axum::Json<Value> {
        axum::Json(match req.as_array() {
            Some(batch) => Value::Array(
                batch
                    .iter()
                    .map(|r| answer(r, chain_id, with_logs))
                    .collect(),
            ),
            None => answer(&req, chain_id, with_logs),
        })
    }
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
                let app = axum::Router::new()
                    .fallback(handler)
                    .with_state((chain_id, with_logs));
                axum::serve(listener, app).await.unwrap();
            })
    });
    url
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Stops a detached `dev` the test leaves behind when an assertion fails before `stop` does.
struct Reap(u64);

impl Drop for Reap {
    fn drop(&mut self) {
        // SAFETY: a plain signal to the pid this test started.
        unsafe { libc::kill(self.0 as libc::pid_t, libc::SIGTERM) };
    }
}

fn run(cwd: &Path, state: &Path, args: &[&str], opt_out: Option<&str>) -> (i32, String, String) {
    let mut c = Command::new(env!("CARGO_BIN_EXE_nuthatch"));
    c.args(args)
        .current_dir(cwd)
        .env("XDG_STATE_HOME", state)
        .env_remove("NUTHATCH_NO_FEEDBACK")
        .stdin(Stdio::null());
    if let Some(v) = opt_out {
        c.env("NUTHATCH_NO_FEEDBACK", v);
    }
    let out = c.output().expect("run nuthatch");
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

fn count(s: &str) -> usize {
    s.matches(MARK).count()
}

fn init_args<'a>(abi: &'a str, dir: &'a str, extra: &[&'a str]) -> Vec<&'a str> {
    let mut a = vec![
        "init",
        WETH,
        "--chain",
        "mainnet",
        "--rpc",
        "http://127.0.0.1:1",
        "--abi",
        abi,
        "--start-block",
        "100",
        "--alias",
        "weth",
        "--dir",
        dir,
    ];
    a.extend_from_slice(extra);
    a
}

#[test]
fn init_prints_the_line_once_and_stdout_is_unchanged() {
    let state = tempfile::tempdir().unwrap();
    let abi_dir = tempfile::tempdir().unwrap();
    let abi = abi_dir.path().join("erc20.json");
    std::fs::write(&abi, ERC20).unwrap();
    let abi = abi.to_str().unwrap();
    let mut stdouts = vec![];
    for (i, opt_out) in [None, Some("1")].into_iter().enumerate() {
        let cwd = tempfile::tempdir().unwrap();
        let dir = cwd.path().join(format!("nest{i}"));
        let dir = dir.to_str().unwrap();
        let (code, stdout, stderr) =
            run(cwd.path(), state.path(), &init_args(abi, dir, &[]), opt_out);
        assert_eq!(code, 0, "{stderr}");
        assert_eq!(
            count(&stderr),
            if opt_out.is_some() { 0 } else { 1 },
            "{stderr}"
        );
        assert!(!stdout.contains("Worked?"));
        if opt_out.is_none() {
            assert!(stderr.contains("title=init%3A%20worked"), "{stderr}");
        }
        // Paths differ by directory name only; compare with it removed.
        stdouts.push(stdout.replace(&format!("nest{i}"), "nest"));
        let cwd_s = cwd.path().to_str().unwrap().to_string();
        stdouts[i] = stdouts[i].replace(&cwd_s, "CWD");
    }
    assert_eq!(
        stdouts[0], stdouts[1],
        "stdout must not depend on the feedback line"
    );
}

#[test]
fn init_json_is_silent_and_failure_prints_the_line() {
    let state = tempfile::tempdir().unwrap();
    let abi_dir = tempfile::tempdir().unwrap();
    let abi = abi_dir.path().join("erc20.json");
    std::fs::write(&abi, ERC20).unwrap();
    let abi = abi.to_str().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let dir = cwd.path().join("j");
    let dir = dir.to_str().unwrap();
    let (code, _, stderr) = run(
        cwd.path(),
        state.path(),
        &init_args(abi, dir, &["--json"]),
        None,
    );
    assert_eq!(code, 0, "{stderr}");
    assert_eq!(count(&stderr), 0, "{stderr}");

    // Failure: an ABI file that does not exist.
    let dir = cwd.path().join("bad");
    let dir = dir.to_str().unwrap();
    let args = init_args("/nonexistent/abi.json", dir, &[]);
    let (code, stdout, stderr) = run(cwd.path(), state.path(), &args, None);
    assert_ne!(code, 0, "{stdout}");
    assert_eq!(count(&stderr), 1, "{stderr}");
    assert!(!stdout.contains("Worked?"));
    let (_, _, stderr) = run(cwd.path(), state.path(), &args, Some("1"));
    assert_eq!(count(&stderr), 0);
}

fn detach_args<'a>(dir: &'a str, rpc: &'a str, listen: &'a str, extra: &[&'a str]) -> Vec<&'a str> {
    let mut a = vec![
        "dev",
        "--detach",
        "--dir",
        dir,
        "--rpc",
        rpc,
        "--listen",
        listen,
        "--no-admin",
        "--backfill",
        "300",
    ];
    a.extend_from_slice(extra);
    a
}

#[test]
fn dev_detach_wait_rows_prints_once_and_obeys_json_and_opt_out() {
    let rpc = serve_rpc(42_161);
    let state = tempfile::tempdir().unwrap();
    for (extra, opt_out, want) in [
        (vec!["--wait-rows"], None, 1),
        (vec!["--wait-rows", "--json"], None, 0),
        (vec![], None, 1),
        (vec![], Some("1"), 0),
    ] {
        let nest = tempfile::tempdir().unwrap();
        scaffold_nest(nest.path(), "usdc", USDC);
        let listen = format!("127.0.0.1:{}", free_port());
        let dir = nest.path().to_str().unwrap();
        let (code, stdout, stderr) = run(
            nest.path(),
            state.path(),
            &detach_args(dir, &rpc, &listen, &extra),
            opt_out,
        );
        assert_eq!(code, 0, "{stdout}{stderr}");
        let _reap = serde_json::from_str::<Value>(stdout.trim())
            .ok()
            .and_then(|v| v["pid"].as_u64())
            .map(Reap);
        assert_eq!(count(&stderr), want, "{extra:?} {opt_out:?}: {stderr}");
        assert!(!stdout.contains("Worked?"));
        let (_, _, _) = run(nest.path(), state.path(), &["stop", "--dir", dir], None);
        // The detached child does not print the line into its log either.
        if let Some(log) = std::fs::read_dir(state.path().join("nuthatch/dev"))
            .into_iter()
            .flatten()
            .flatten()
            .find(|e| e.path().extension().is_some_and(|x| x == "log"))
        {
            assert_eq!(count(&std::fs::read_to_string(log.path()).unwrap()), 0);
        }
    }
}

#[test]
fn dev_detach_failure_prints_the_line() {
    let rpc = serve_rpc(42_161);
    let state = tempfile::tempdir().unwrap();
    let nest = tempfile::tempdir().unwrap();
    scaffold_nest(nest.path(), "usdc", USDC);
    let dir = nest.path().to_str().unwrap();
    // Port in use.
    let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let listen = held.local_addr().unwrap().to_string();
    let (code, stdout, stderr) = run(
        nest.path(),
        state.path(),
        &detach_args(dir, &rpc, &listen, &[]),
        None,
    );
    assert_ne!(code, 0, "{stdout}");
    assert_eq!(count(&stderr), 1, "{stderr}");
    let (_, _, stderr) = run(
        nest.path(),
        state.path(),
        &detach_args(dir, &rpc, &listen, &[]),
        Some("1"),
    );
    assert_eq!(count(&stderr), 0, "{stderr}");
}

#[test]
fn foreground_dev_prints_once_when_rows_land_and_not_again() {
    let rpc = serve_rpc(42_161);
    let nest = tempfile::tempdir().unwrap();
    scaffold_nest(nest.path(), "usdc", USDC);
    let port = free_port();
    let listen = format!("127.0.0.1:{port}");
    let err_path = nest.path().join("stderr.txt");
    let mut child = Command::new(env!("CARGO_BIN_EXE_nuthatch"))
        .args([
            "dev",
            "--dir",
            nest.path().to_str().unwrap(),
            "--rpc",
            &rpc,
            "--listen",
            &listen,
        ])
        .args(["--no-admin", "--backfill", "300"])
        .env_remove("NUTHATCH_NO_FEEDBACK")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(std::fs::File::create(&err_path).unwrap())
        .spawn()
        .unwrap();
    let seen = |p: &Path| count(&std::fs::read_to_string(p).unwrap_or_default());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(90);
    while seen(&err_path) == 0 && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(250));
    }
    assert_eq!(seen(&err_path), 1, "the line appears once rows land");
    // Several more polls and heartbeats go by.
    std::thread::sleep(std::time::Duration::from_secs(4));
    // SAFETY: a plain signal to the child this test started.
    unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGTERM) };
    let _ = child.wait();
    assert_eq!(seen(&err_path), 1, "never repeated, not even on exit");
}

#[test]
fn foreground_dev_failure_prints_the_line_once() {
    let rpc = serve_rpc(42_161);
    let nest = tempfile::tempdir().unwrap();
    scaffold_nest(nest.path(), "usdc", USDC);
    let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let listen = held.local_addr().unwrap().to_string();
    let state = tempfile::tempdir().unwrap();
    let args = [
        "dev",
        "--dir",
        nest.path().to_str().unwrap(),
        "--rpc",
        &rpc,
        "--listen",
        &listen,
    ];
    let (code, stdout, stderr) = run(nest.path(), state.path(), &args, None);
    assert_ne!(code, 0, "{stdout}");
    assert_eq!(count(&stderr), 1, "{stderr}");
    let (_, _, stderr) = run(nest.path(), state.path(), &args, Some("1"));
    assert_eq!(count(&stderr), 0, "{stderr}");
}

#[test]
fn init_refuses_the_npm_cache_in_the_working_directory() {
    let cwd = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    std::fs::create_dir(cwd.path().join(".npm")).unwrap();
    let abi = state.path().join("erc20.json");
    std::fs::write(&abi, ERC20).unwrap();
    let args = init_args(abi.to_str().unwrap(), "nest", &[]);
    let (code, _, err) = run(cwd.path(), state.path(), &args[..args.len() - 2], None);
    assert_ne!(code, 0, "{err}");
    assert!(err.contains(".npm") && err.contains("--dir"), "{err}");
    assert!(!cwd.path().join("nuthatch.toml").exists());
    let (code, _, err) = run(cwd.path(), state.path(), &args, None);
    assert_eq!(code, 0, "{err}");
}

/// #3392: `init` and `dev` hints are pasteable both from the binary and from the npm wrapper.
#[test]
fn init_and_dev_next_steps_name_the_launcher() {
    let rpc = serve_rpc(42_161);
    let state = tempfile::tempdir().unwrap();
    let abi_dir = tempfile::tempdir().unwrap();
    let abi = abi_dir.path().join("erc20.json");
    std::fs::write(&abi, ERC20).unwrap();
    for (via, program) in [("", "nuthatch"), ("npx", "npx -y nuthatch-indexer")] {
        let cwd = tempfile::tempdir().unwrap();
        let hints = |args: &[&str]| {
            let out = Command::new(env!("CARGO_BIN_EXE_nuthatch"))
                .args(args)
                .current_dir(cwd.path())
                .env("XDG_STATE_HOME", state.path())
                .env("NUTHATCH_INVOKED_VIA", via)
                .stdin(Stdio::null())
                .output()
                .expect("run nuthatch");
            let text = String::from_utf8_lossy(&out.stdout).into_owned()
                + &String::from_utf8_lossy(&out.stderr);
            assert!(out.status.success(), "{args:?}: {text}");
            text
        };

        let text = hints(&init_args(abi.to_str().unwrap(), "w", &[]));
        for wanted in ["next:  ", "       "] {
            let command = if wanted == "next:  " { "dev" } else { "mcp" };
            let line = format!("{wanted}{program} {command}");
            assert!(text.contains(&line), "{line}: {text}");
        }

        let nest = tempfile::tempdir().unwrap();
        scaffold_nest(nest.path(), "usdc", USDC);
        let dir = nest.path().to_str().unwrap();
        let listen = format!("127.0.0.1:{}", free_port());
        let text = hints(&detach_args(dir, &rpc, &listen, &["--wait-rows"]));
        let pid = text
            .split("(pid ")
            .nth(1)
            .and_then(|s| s.split(')').next())
            .and_then(|s| s.parse().ok());
        let _reap = pid.map(Reap);
        assert!(text.contains(&format!("{program} sql ")), "{text}");
        assert!(text.contains(&format!("{program} stop ")), "{text}");
        hints(&["stop", "--dir", dir]);
    }
}

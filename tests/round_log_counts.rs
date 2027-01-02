//! A node may cut an `eth_getLogs` answer short with HTTP 200 and no error at a round cap. A
//! multi-block answer holding a multiple of 1,000 logs is asked again in halves, so nothing is lost,
//! and a chain that really holds a round number of logs still finishes, also when the node limits
//! the request rate.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use axum::{extract::State, http::StatusCode, response::IntoResponse, routing::post, Json, Router};
use common::tape::*;
use nuthatch::{analytics, indexer, rpc::RpcClient};
use serde_json::{json, Value};

const TIP: u64 = 300;

/// `per_block` transfers in each of the blocks from 147 up.
fn logs_per_block(per_block: &[u64]) -> Vec<nuthatch::rpc::Log> {
    let (a, b) = (account(1), account(2));
    (147..)
        .zip(per_block)
        .flat_map(|(n, &k)| (0..k).map(move |i| (n, i)))
        .map(|(n, i)| transfer_log(USDC, n, i, &block_hash(n, 0), &a, &b, 1))
        .collect()
}

fn number(v: &Value) -> u64 {
    v.as_str()
        .and_then(|s| u64::from_str_radix(s.trim_start_matches("0x"), 16).ok())
        .unwrap_or(TIP)
}

/// `cap`: the logs the node answers with at most, saying nothing.
fn answer(req: &Value, cap: usize, logs: &[nuthatch::rpc::Log]) -> Value {
    let id = req["id"].clone();
    let result = match req["method"].as_str().unwrap_or_default() {
        "eth_chainId" => json!("0xa4b1"),
        "eth_blockNumber" => json!(format!("0x{TIP:x}")),
        "eth_getBlockByNumber" => {
            // Below the tip: a `finalized` at the tip is distrusted (#1667) and nothing would seal.
            let n = match req["params"][0].as_str() {
                Some("finalized") => TIP - 1,
                _ => number(&req["params"][0]),
            };
            json!({"number": format!("0x{n:x}"), "hash": block_hash(n, 0),
                   "parentHash": block_hash(n.saturating_sub(1), 0),
                   "timestamp": format!("0x{:x}", 1_700_000_000 + n),
                   "logsBloom": format!("0x{}", "f".repeat(512)), "transactions": []})
        }
        "eth_getLogs" => {
            let f = &req["params"][0];
            let (from, to) = (number(&f["fromBlock"]), number(&f["toBlock"]));
            let mut hit: Vec<Value> = logs
                .iter()
                .filter(|l| (from..=to).contains(&l.block_number))
                .map(|l| {
                    json!({"address": l.address, "topics": l.topics, "data": l.data,
                           "blockNumber": format!("0x{:x}", l.block_number),
                           "blockHash": l.block_hash, "transactionHash": l.tx_hash,
                           "logIndex": format!("0x{:x}", l.log_index), "removed": false})
                })
                .collect();
            hit.truncate(cap);
            json!(hit)
        }
        _ => Value::Null,
    };
    json!({"jsonrpc": "2.0", "id": id, "result": result})
}

/// `eth_getLogs` calls a second, and in one burst; the rest are answered HTTP 429.
struct Limit {
    per_second: f64,
    bucket: Mutex<(f64, Instant)>,
}

impl Limit {
    fn new(per_second: f64) -> Self {
        Limit {
            per_second,
            bucket: Mutex::new((per_second, Instant::now())),
        }
    }

    fn admits(&self) -> bool {
        let mut bucket = self.bucket.lock().unwrap();
        let (tokens, at) = *bucket;
        let tokens = (tokens + at.elapsed().as_secs_f64() * self.per_second).min(self.per_second);
        let ok = tokens >= 1.0;
        *bucket = (if ok { tokens - 1.0 } else { tokens }, Instant::now());
        ok
    }
}

type Served = Arc<(usize, Vec<nuthatch::rpc::Log>, Option<Limit>)>;

async fn serve(cap: usize, logs: Vec<nuthatch::rpc::Log>) -> String {
    serve_limited(cap, logs, None).await
}

async fn serve_limited(cap: usize, logs: Vec<nuthatch::rpc::Log>, limit: Option<Limit>) -> String {
    let app = Router::new()
        .route(
            "/",
            post(
                |State(served): State<Served>, Json(req): Json<Value>| async move {
                    let (cap, logs, limit) = &*served;
                    if req["method"] == "eth_getLogs" && limit.as_ref().is_some_and(|l| !l.admits())
                    {
                        return StatusCode::TOO_MANY_REQUESTS.into_response();
                    }
                    Json(match req.as_array() {
                        Some(batch) => batch.iter().map(|r| answer(r, *cap, logs)).collect(),
                        None => answer(&req, *cap, logs),
                    })
                    .into_response()
                },
            ),
        )
        .with_state(Arc::new((cap, logs, limit)));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await });
    format!("http://{addr}/")
}

async fn every_log_arrives(cap: usize, logs: Vec<nuthatch::rpc::Log>, seal_direct: bool) {
    every_log_arrives_limited(cap, logs, None, seal_direct).await;
}

async fn every_log_arrives_limited(
    cap: usize,
    logs: Vec<nuthatch::rpc::Log>,
    limit: Option<Limit>,
    seal_direct: bool,
) {
    let total = logs.len();
    let dir = tempfile::tempdir().unwrap();
    let cfg = scaffold_nest(dir.path(), "usdc", USDC);
    let rpc = Arc::new(RpcClient::new(vec![serve_limited(cap, logs, limit).await]).unwrap());
    let rt = indexer::spawn_nest(
        rpc,
        dir.path().to_path_buf(),
        cfg,
        Some(TIP),
        seal_direct,
        1,
        None,
        false,
        None,
    )
    .await
    .expect("spawn_nest");
    let store = rt.state.store.clone();
    let done = wait_until(POLL_TIMEOUT, || {
        store
            .get_meta("last_block")
            .ok()
            .flatten()
            .and_then(|b| b.parse::<u64>().ok())
            .is_some_and(|b| b >= TIP)
    })
    .await;
    rt.ingest.abort();
    assert!(done, "the nest did not get past the round blocks");

    let table = transfer_table("usdc");
    let rows = if seal_direct {
        analytics::query(dir.path(), &format!("SELECT block_number FROM \"{table}\""))
            .unwrap()
            .len()
    } else {
        store.hot_rows_by_table().unwrap()[&table].len()
    };
    assert_eq!(rows, total);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_tip_loop_refetches_a_silently_capped_answer() {
    every_log_arrives(1_000, logs_per_block(&[400; 4]), false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_tip_loop_finishes_on_honest_round_counts() {
    let logs = logs_per_block(&[1_000, 500, 500, 2_000]);
    every_log_arrives(usize::MAX, logs, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn seal_direct_refetches_a_silently_capped_answer() {
    every_log_arrives(1_000, logs_per_block(&[400; 4]), true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn seal_direct_finishes_on_honest_round_counts() {
    let logs = logs_per_block(&[1_000, 500, 500, 2_000]);
    every_log_arrives(usize::MAX, logs, true).await;
}

/// One honest 1,000-log block, and HTTP 429 once the halves that verify it outrun the limit: the
/// halves already fetched must be kept, or the same range is asked for again for ever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_tip_loop_finishes_a_round_count_behind_a_rate_limit() {
    let limit = Some(Limit::new(3.0));
    every_log_arrives_limited(usize::MAX, logs_per_block(&[1_000]), limit, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn seal_direct_finishes_a_round_count_behind_a_rate_limit() {
    let limit = Some(Limit::new(3.0));
    every_log_arrives_limited(usize::MAX, logs_per_block(&[1_000]), limit, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_silent_cap_of_2000_loses_nothing() {
    every_log_arrives(2_000, logs_per_block(&[1_500; 2]), false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_silent_cap_of_10000_loses_nothing() {
    every_log_arrives(10_000, logs_per_block(&[6_000; 2]), false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bench_verifies_round_counts_in_fixed_windows_and_on_adaptive_replay() {
    let dir = tempfile::tempdir().unwrap();
    scaffold_nest(dir.path(), "usdc", USDC);
    let rpc = serve(usize::MAX, logs_per_block(&[500, 500])).await;
    let work = tempfile::tempdir().unwrap();
    let tape = work.path().join("tape");
    for mode in ["fixed", "direct", "record", "replay"] {
        let out = work.path().join(mode);
        let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_nuthatch"));
        cmd.args([
            "bench", "backfill", "--from", "147", "--to", "148", "--runs", "1", "--dir",
        ])
        .arg(dir.path())
        .arg("--out")
        .arg(&out);
        if mode != "replay" {
            cmd.arg("--rpc").arg(&rpc);
        }
        match mode {
            "direct" => {
                cmd.arg("--seal-direct");
            }
            "record" | "replay" => {
                cmd.arg("--window-adaptive")
                    .arg(format!("--{mode}"))
                    .arg(&tape);
            }
            _ => {}
        }
        let result = cmd.output().unwrap();
        assert!(
            result.status.success(),
            "{mode}: {}",
            String::from_utf8_lossy(&result.stderr)
        );
        let report: Value = serde_json::from_slice(&std::fs::read(out).unwrap()).unwrap();
        assert_eq!(report["events"], 1000, "{mode}");
    }
}

/// An endpoint that never lets a half through: the call ends with the throttle, after pausing, and
/// hands back no part of the range.
#[tokio::test]
async fn a_rate_limit_that_never_lifts_ends_in_an_error() {
    let app = Router::new().route(
        "/",
        post(
            |State(calls): State<Arc<AtomicUsize>>, Json(req): Json<Value>| async move {
                if calls.fetch_add(1, Ordering::SeqCst) > 0 {
                    return StatusCode::TOO_MANY_REQUESTS.into_response();
                }
                Json(answer(&req, usize::MAX, &logs_per_block(&[1_000]))).into_response()
            },
        ),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    let app = app.with_state(calls.clone());
    tokio::spawn(async move { axum::serve(listener, app).await });

    let rpc = RpcClient::new(vec![url]).unwrap();
    let topics =
        [transfer_log(USDC, 147, 0, "0x00", &account(1), &account(2), 1).topics[0].clone()];
    let (result, pauses) = nuthatch::rpc::RETRY_PAUSES
        .scope(Default::default(), async {
            let result = rpc.get_logs(&[USDC.to_string()], &topics, 147, 150).await;
            let pauses = nuthatch::rpc::RETRY_PAUSES.with(|p| p.borrow().len());
            (result, pauses)
        })
        .await;
    assert!(format!("{:#}", result.unwrap_err()).contains("429"));
    assert!(
        calls.load(Ordering::SeqCst) <= 13,
        "the halves are not asked for ever"
    );
    assert!(pauses >= 11, "each re-ask waits first");
}

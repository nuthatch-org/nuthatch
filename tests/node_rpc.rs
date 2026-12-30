//! `POST /rpc` (#3277): `eth_getLogs` from the nest's own data only when it is provably complete,
//! everything else forwarded.

mod common;

use std::sync::{Arc, Mutex};

use common::tape::*;
use nuthatch::node_rpc::Node;
use nuthatch::serve::{self, SharedNest};
use serde_json::{json, Value};

const TIP: u64 = 20;
const SEALED: u64 = 10;
const APPROVAL: &str = "0x8c5be1e5ebec7d5bd14f71427d1e84f3dd0314c0f7b2291e5b200ac8c7c3b925";

/// An upstream that fails `eth_getLogs`, answers every other method, and records what it was sent.
async fn upstream() -> (String, Arc<Mutex<Vec<Value>>>) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let record = seen.clone();
    let answer = move |axum::Json(body): axum::Json<Value>| {
        record.lock().unwrap().push(body.clone());
        let one = |r: &Value| {
            if r["method"] == "eth_getLogs" {
                json!({"jsonrpc":"2.0","id":r["id"],"error":{"code":-32000,"message":"no logs here"}})
            } else {
                json!({"jsonrpc":"2.0","id":r["id"],"result":"0xabc"})
            }
        };
        let out = match body.as_array() {
            Some(batch) => Value::Array(batch.iter().map(one).collect()),
            None => one(&body),
        };
        async move { axum::Json(out) }
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let app = axum::Router::new().route("/", axum::routing::post(answer));
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (url, seen)
}

struct Fixture {
    url: String,
    http: reqwest::Client,
    seen: Arc<Mutex<Vec<Value>>>,
    logs: Vec<nuthatch::rpc::Log>,
    _ingest: tokio::task::JoinHandle<anyhow::Result<()>>,
    _dir: tempfile::TempDir,
}

/// A nest holding blocks 1..=[`TIP`] of `Transfer`s, sealed to [`SEALED`] and hot above it.
/// `garbled` adds a `Transfer` log that cannot decode to that block.
async fn fixture(garbled: Option<u64>) -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let cfg = scaffold_nest(dir.path(), "usdc", USDC);
    let tape = Arc::new(TapeSource::new());
    let mut logs = Vec::new();
    for b in 0..=TIP {
        let transfers = [
            (account(1), account(2), 5 + b as u128),
            (account(3), account(4), u128::MAX),
        ];
        let transfers: Vec<(&str, &str, u128)> = transfers
            .iter()
            .map(|(f, t, v)| (f.as_str(), t.as_str(), *v))
            .collect();
        let address = USDC.to_lowercase();
        let mut block = transfers_block(b, 0, 1_700_000_000 + b, &address, &transfers);
        // One source knows the transaction position of the first log only.
        block.logs[0].tx_index = Some(7);
        if garbled == Some(b) {
            let mut bad = block.logs[1].clone();
            bad.log_index = 2;
            bad.topics.truncate(2);
            block.logs.push(bad);
        }
        if b >= 1 {
            logs.extend(block.logs.iter().cloned());
        }
        tape.insert_block(b, block);
    }
    tape.advance_tip_to(TIP);
    tape.advance_finalized_to(SEALED);
    let rt = nuthatch::indexer::spawn_nest(
        tape.clone(),
        dir.path().to_path_buf(),
        cfg,
        Some(TIP),
        true,
        1,
        None,
        false,
        None,
    )
    .await
    .expect("spawn_nest");
    let store = rt.state.store.clone();
    let done = wait_until(POLL_TIMEOUT, || {
        store.get_meta("last_block").ok().flatten() == Some(TIP.to_string())
    })
    .await;
    assert!(done, "the nest did not reach the tip");
    assert!(store.sealed_through() > 0, "nothing was sealed");

    let (upstream, seen) = upstream().await;
    let registry = Arc::new(
        nuthatch::registry::from_nest(
            dir.path(),
            &nuthatch::config::Config::load(dir.path()).unwrap(),
        )
        .unwrap(),
    );
    let mut state = rt.state;
    state.node = Node::new(
        vec![upstream],
        registry,
        vec![(USDC.to_lowercase(), 1)],
        false,
    )
    .map(Arc::new);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let app = serve::router(SharedNest::new(state));
    tokio::spawn(serve::serve_bound(listener, app, None));
    Fixture {
        url,
        http: reqwest::Client::new(),
        seen,
        logs,
        _ingest: rt.ingest,
        _dir: dir,
    }
}

impl Fixture {
    async fn post(&self, body: &Value) -> Value {
        self.http
            .post(format!("{}/rpc", self.url))
            .json(body)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap()
    }

    fn upstream_calls(&self) -> usize {
        self.seen.lock().unwrap().len()
    }
}

fn get_logs(address: &str, topics: Value, from: u64, to: u64) -> Value {
    json!({"jsonrpc":"2.0","id":1,"method":"eth_getLogs","params":[{
        "address": address, "topics": topics,
        "fromBlock": format!("{from:#x}"), "toBlock": format!("{to:#x}"),
    }]})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_covered_filter_is_answered_from_the_nest_as_the_chain_would() {
    let f = fixture(None).await;
    let answer = f
        .post(&get_logs(USDC, json!([TRANSFER_TOPIC0]), 1, TIP))
        .await;
    let got = answer["result"]
        .as_array()
        .unwrap_or_else(|| panic!("{answer}"));
    assert_eq!(got.len(), f.logs.len());
    for (got, want) in got.iter().zip(&f.logs) {
        assert_eq!(got["address"], want.address);
        assert_eq!(got["topics"], json!(want.topics));
        assert_eq!(got["data"], want.data);
        assert_eq!(got["blockNumber"], format!("{:#x}", want.block_number));
        assert_eq!(got["blockHash"], want.block_hash);
        assert_eq!(got["transactionHash"], want.tx_hash);
        assert_eq!(got["logIndex"], format!("{:#x}", want.log_index));
        let index = want.tx_index.map(|i| json!(format!("{i:#x}")));
        assert_eq!(got.get("transactionIndex"), index.as_ref(), "{got}");
    }

    // A later position narrows the answer.
    let from = &f.logs[0].topics[1];
    let narrowed = f
        .post(&get_logs(USDC, json!([[TRANSFER_TOPIC0], from]), 1, TIP))
        .await;
    assert_eq!(narrowed["result"].as_array().unwrap().len(), TIP as usize);
    assert_eq!(f.upstream_calls(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn anything_the_nest_cannot_prove_is_forwarded() {
    let f = fixture(None).await;
    let topic = json!([TRANSFER_TOPIC0]);
    for (why, request) in [
        ("past the head", get_logs(USDC, topic.clone(), 1, TIP + 1)),
        ("before the start", get_logs(USDC, topic.clone(), 0, TIP)),
        ("unknown address", get_logs(ARB, topic.clone(), 1, TIP)),
        ("no topic0", get_logs(USDC, json!([]), 1, TIP)),
        (
            "an event not stored",
            get_logs(USDC, json!([[TRANSFER_TOPIC0, APPROVAL]]), 1, TIP),
        ),
    ] {
        let before = f.upstream_calls();
        let answer = f.post(&request).await;
        assert_eq!(
            answer["error"]["message"], "no logs here",
            "{why}: {answer}"
        );
        assert_eq!(f.upstream_calls(), before + 1, "{why}");
        assert_eq!(*f.seen.lock().unwrap().last().unwrap(), request, "{why}");
    }

    // Other methods, alone and beside a local answer in one batch.
    let call = json!({"jsonrpc":"2.0","id":2,"method":"eth_blockNumber","params":[]});
    assert_eq!(f.post(&call).await["result"], "0xabc");
    let batch = f.post(&json!([call, get_logs(USDC, topic, 1, 1)])).await;
    assert_eq!(batch[0]["result"], "0xabc", "{batch}");
    assert_eq!(batch[1]["result"].as_array().unwrap().len(), 2, "{batch}");

    let metrics = f
        .http
        .get(format!("{}/metrics", f.url))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    for line in [
        "nuthatch_node_rpc_requests_total{route=\"local\"} 1",
        "nuthatch_node_rpc_requests_total{route=\"forwarded\"} 7",
    ] {
        assert!(metrics.contains(line), "{line}\n{metrics}");
    }

    let foreign = f
        .http
        .post(format!("{}/rpc", f.url))
        .header("origin", "https://evil.example")
        .json(&call)
        .send()
        .await
        .unwrap();
    assert_eq!(foreign.status(), 403);
    let proxied = f
        .http
        .post(format!("{}/rpc", f.url))
        .header("x-forwarded-for", "203.0.113.9")
        .json(&call)
        .send()
        .await
        .unwrap();
    assert_eq!(proxied.status(), 403);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_log_that_did_not_decode_stops_local_answers() {
    // One in the sealed backfill, one in the blocks the tip path commits.
    for block in [3, SEALED + 5] {
        let f = fixture(Some(block)).await;
        let answer = f
            .post(&get_logs(USDC, json!([TRANSFER_TOPIC0]), 1, TIP))
            .await;
        assert_eq!(answer["error"]["message"], "no logs here", "{answer}");
    }
}

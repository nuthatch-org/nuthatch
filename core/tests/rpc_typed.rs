//! #3426: `eth_getLogs` and single header reads are parsed straight from the response bytes. Held to
//! what the `Value` route did, and to an allocation budget.

use nuthatch_core::rpc::{Log, Reply, RpcClient, Transport, TransportError};
use serde_json::{json, Value};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::{Arc, Mutex};
use std::time::Duration;

thread_local! {
    static ALLOCS: Cell<(u64, u64)> = const { Cell::new((0, 0)) };
}

struct Counting;

fn count(size: usize) {
    let _ = ALLOCS.try_with(|c| {
        let (n, bytes) = c.get();
        c.set((n + 1, bytes + size as u64));
    });
}

// SAFETY: every call is `System`'s, with the caller's own arguments.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        count(l.size());
        System.alloc(l)
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        System.dealloc(p, l)
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, size: usize) -> *mut u8 {
        count(size);
        System.realloc(p, l, size)
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

/// What every endpoint answers: a status and a body, or no answer at all.
static ANSWER: Mutex<Option<(u16, Arc<str>)>> = Mutex::new(None);
/// `ANSWER` is one per process, so the tests take turns.
static TURN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct Canned;
struct CannedReply(u16, Option<bytes::Bytes>);

#[async_trait::async_trait]
impl Transport for Canned {
    type Reply = CannedReply;
    fn build(_: Duration) -> anyhow::Result<Self> {
        Ok(Canned)
    }
    async fn post(&self, _: &str, _: &Value) -> Result<CannedReply, TransportError> {
        match ANSWER.lock().unwrap().clone() {
            Some((status, body)) => Ok(CannedReply(
                status,
                Some(bytes::Bytes::copy_from_slice(body.as_bytes())),
            )),
            None => Err(TransportError {
                timed_out: false,
                error: anyhow::anyhow!("connection refused"),
            }),
        }
    }
}

#[async_trait::async_trait]
impl Reply for CannedReply {
    fn status(&self) -> u16 {
        self.0
    }
    fn status_line(&self) -> String {
        self.0.to_string()
    }
    fn retry_after(&self) -> Option<String> {
        None
    }
    fn content_length(&self) -> Option<u64> {
        self.1.as_ref().map(|b| b.len() as u64)
    }
    async fn text(self) -> Result<String, TransportError> {
        Ok(String::from_utf8_lossy(&self.1.unwrap_or_default()).into_owned())
    }
    async fn json(self) -> Result<Value, TransportError> {
        unreachable!("single calls read bytes")
    }
    async fn chunk(&mut self) -> Result<Option<bytes::Bytes>, TransportError> {
        Ok(self.1.take())
    }
}

fn answers(status: u16, body: impl Into<Arc<str>>) -> RpcClient<Canned> {
    *ANSWER.lock().unwrap() = Some((status, body.into()));
    client()
}

fn client() -> RpcClient<Canned> {
    RpcClient::new(vec!["canned".into()]).unwrap()
}

fn log(i: u64) -> Value {
    let word = |n: u64| format!("0x{n:064x}");
    json!({
        "address": "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48",
        "topics": [word(0xddf2), word(i), word(i + 1)],
        "data": word(1_000_000 + i),
        "blockNumber": format!("0x{:x}", 100 + i / 100),
        "blockHash": word(100 + i / 100),
        "blockTimestamp": "0x65a1f000",
        "transactionHash": word(i),
        "transactionIndex": format!("0x{:x}", i % 100),
        "logIndex": format!("0x{:x}", i % 100),
        "removed": false,
    })
}

fn reply(result: Value) -> String {
    json!({ "jsonrpc": "2.0", "id": 1, "result": result }).to_string()
}

/// The route before #3426: a tree of the whole response, `result` cloned out of it.
fn by_tree(body: &str) -> Result<Vec<Log>, String> {
    let resp: Value = serde_json::from_str(body).map_err(|_| "malformed response".to_string())?;
    if let Some(e) = resp.get("error").filter(|e| !e.is_null()) {
        return Err(format!("rpc error: {e}"));
    }
    let result = resp.get("result").ok_or("rpc response had no result")?;
    result
        .as_array()
        .ok_or("eth_getLogs did not return an array")?
        .iter()
        .filter(|l| l.get("removed").and_then(Value::as_bool) != Some(true))
        .map(|l| Log::from_rpc(l).map_err(|e| e.to_string()))
        .collect()
}

async fn get_logs(rpc: &RpcClient<Canned>) -> anyhow::Result<Vec<Log>> {
    rpc.get_logs(&[], &[], 100, 200).await
}

async fn assert_parity(body: String) {
    let got = get_logs(&answers(200, body.as_str())).await;
    match (by_tree(&body), got) {
        (Ok(a), Ok(b)) => assert_eq!(format!("{a:?}"), format!("{b:?}"), "{body}"),
        (Err(a), Err(b)) => assert!(format!("{b:#}").contains(&a), "{body}: {b:#} lacks {a}"),
        (a, b) => panic!("{body}: tree {a:?}, typed {b:?}"),
    }
}

fn edited(key: &str, value: Option<Value>) -> Value {
    let mut l = log(1);
    match value {
        Some(v) => l[key] = v,
        None => {
            l.as_object_mut().unwrap().remove(key);
        }
    }
    l
}

#[tokio::test]
async fn logs_read_as_the_value_tree_read_them() {
    let _turn = TURN.lock().await;
    assert_parity(reply(json!([log(0), log(1), log(2)]))).await;
    assert_parity(reply(json!([]))).await;
    let odd = [
        ("topics", None),
        ("topics", Some(json!(null))),
        ("topics", Some(json!(["0xaa", null]))),
        ("data", None),
        ("data", Some(json!(null))),
        ("blockHash", Some(json!(null))),
        ("address", None),
        ("blockNumber", Some(json!("0xzz"))),
        ("transactionHash", Some(json!(null))),
        ("logIndex", Some(json!("0x100000"))),
        ("logIndex", None),
        ("transactionIndex", None),
        ("transactionIndex", Some(json!(null))),
        ("transactionIndex", Some(json!(7))),
        ("transactionIndex", Some(json!(true))),
        ("removed", Some(json!(true))),
        ("removed", Some(json!("true"))),
        ("blockTimestamp", Some(json!(12))),
        ("extra", Some(json!({"nested": [1, 2]}))),
    ];
    for (key, value) in odd {
        assert_parity(reply(json!([log(0), edited(key, value)]))).await;
    }
    // A removed entry is skipped however malformed it is.
    assert_parity(reply(json!([{"removed": true}, log(0)]))).await;
    // An array of a log's fields is not a log.
    let fields = json!([
        "0x1",
        [],
        "0x",
        "0x64",
        "0xb",
        "0xt",
        "0x0",
        null,
        null,
        null
    ]);
    assert_parity(reply(json!([fields]))).await;
}

#[tokio::test]
async fn envelopes_read_as_the_value_tree_read_them() {
    let _turn = TURN.lock().await;
    let one = log(0).to_string();
    for body in [
        r#"{"jsonrpc":"2.0","id":1,"result":null}"#.to_string(),
        r#"{"jsonrpc":"2.0","id":1}"#.to_string(),
        r#"{"result":{"not":"an array"}}"#.to_string(),
        format!(r#"{{"error":null,"result":[{one}]}}"#),
        r#"{"error":{"code":-32000,"message":"boom"}}"#.to_string(),
        format!(r#"{{"error":{{"code":-32000,"message":"boom"}},"result":[{one}]}}"#),
        format!(r#"{{"result":null,"result":[{one}]}}"#),
        r#"[null,[]]"#.to_string(),
        "<html>bad gateway</html>".to_string(),
        r#"{"result":["#.to_string(),
    ] {
        assert_parity(body).await;
    }
}

#[tokio::test]
async fn transport_and_http_failures_are_still_reported() {
    let _turn = TURN.lock().await;
    for status in [429, 500] {
        let err = get_logs(&answers(status, "slow down")).await.unwrap_err();
        assert!(
            format!("{err:#}").contains(&format!("HTTP {status}")),
            "{err:#}"
        );
    }
    let rpc = client();
    *ANSWER.lock().unwrap() = None;
    let err = get_logs(&rpc).await.unwrap_err();
    assert!(format!("{err:#}").contains("connection refused"), "{err:#}");
}

#[tokio::test]
async fn header_reads_keep_their_fields_and_their_nulls() {
    let _turn = TURN.lock().await;
    let rpc = answers(
        200,
        reply(json!({"hash": "0xh", "number": "0x2a", "timestamp": "0x10"})),
    );
    assert_eq!(
        rpc.block_record(42).await.unwrap(),
        Some(("0xh".into(), Some(16)))
    );
    assert_eq!(rpc.block_hash(42).await.unwrap().as_deref(), Some("0xh"));
    assert_eq!(rpc.finalized_block().await.unwrap(), Some(42));
    for absent in [
        json!(null),
        json!({}),
        json!({"hash": 1, "number": 1}),
        json!([]),
    ] {
        let rpc = answers(200, reply(absent));
        assert_eq!(rpc.block_record(42).await.unwrap(), None);
        assert_eq!(rpc.finalized_block().await.unwrap(), None);
    }
    // One ill-typed field does not take the others with it.
    let rpc = answers(200, reply(json!({"hash": "0xh", "timestamp": 16})));
    assert_eq!(
        rpc.block_record(42).await.unwrap(),
        Some(("0xh".into(), None))
    );
    let rpc = answers(200, r#"{"id":1}"#);
    let err = rpc.block_hash(42).await.unwrap_err();
    assert!(format!("{err:#}").contains("had no result"), "{err:#}");
}

/// Allocations and bytes asked for on this thread while `f` ran.
async fn counted<F: std::future::Future>(f: F) -> (F::Output, u64, u64) {
    let (n0, b0) = ALLOCS.get();
    let out = f.await;
    let (n1, b1) = ALLOCS.get();
    (out, n1 - n0, b1 - b0)
}

#[tokio::test]
async fn hot_reads_stay_within_their_allocation_budget() {
    let _turn = TURN.lock().await;
    // Not a round thousand: a multi-block answer holding one is asked for again.
    const LOGS: u64 = 2_001;
    let rpc = answers(200, reply((0..LOGS).map(log).collect()));
    let (logs, n, bytes) = counted(get_logs(&rpc)).await;
    assert_eq!(logs.unwrap().len() as u64, LOGS);
    println!("eth_getLogs, {LOGS} logs: {n} allocations, {bytes} bytes");
    // Eight owned fields a `Log`, and a little for the request and the collections.
    assert!(n < LOGS * 9, "{n} allocations for {LOGS} logs");

    let hashes: Vec<String> = (0..200).map(|i| format!("0x{i:064x}")).collect();
    let header = json!({
        "hash": format!("0x{:064x}", 1), "number": "0x2a", "timestamp": "0x65a1f000",
        "logsBloom": format!("0x{}", "0".repeat(512)), "transactions": hashes,
    });
    let rpc = answers(200, reply(header));
    let (record, n, bytes) = counted(rpc.block_record(42)).await;
    assert!(record.unwrap().is_some());
    println!("block_record, 200 transactions: {n} allocations, {bytes} bytes");
    assert!(n < 100, "{n} allocations for one header");
}

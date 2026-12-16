//! The node's JSON-RPC client: `nuthatch-core`'s [`nuthatch_core::rpc::RpcClient`], which holds every
//! decision, posting through reqwest (RFC-0075 §5).

pub use nuthatch_core::rpc::*;
#[cfg(test)]
use nuthatch_decode::rpc::parse_hex_u64;
#[cfg(test)]
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use serde_json::Value;
use std::time::Duration;

pub type RpcClient = nuthatch_core::rpc::RpcClient<Http>;

/// Sent on every RPC request. Cloudflare-fronted public RPCs (rpc.xinfin.network) answer 403 to a
/// request with no `User-Agent` at all. Fixed and version-only: it names the software, never the
/// operator, so non-negotiable 3 holds.
const USER_AGENT: &str = concat!("nuthatch/", env!("CARGO_PKG_VERSION"));

/// Bound on the connect phase alone. A dead or blackholed endpoint then costs this before failover,
/// not the whole request deadline (#3356). Capped by the request timeout for short-lived clients.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

/// reqwest, counting into the process's Prometheus series.
pub struct Http(reqwest::Client);

pub struct HttpReply(reqwest::Response);

fn read_error(e: reqwest::Error) -> TransportError {
    TransportError {
        timed_out: e.is_timeout(),
        error: anyhow::Error::new(e),
    }
}

#[async_trait::async_trait]
impl Transport for Http {
    type Reply = HttpReply;

    fn build(timeout: Duration) -> anyhow::Result<Self> {
        Ok(Self(
            reqwest::Client::builder()
                .connect_timeout(CONNECT_TIMEOUT.min(timeout))
                .timeout(timeout)
                .user_agent(USER_AGENT)
                .build()?,
        ))
    }

    async fn post(&self, url: &str, body: &Value) -> Result<HttpReply, TransportError> {
        self.0
            .post(url)
            .json(body)
            .send()
            .await
            .map(HttpReply)
            .map_err(|e| TransportError {
                timed_out: e.is_timeout(),
                error: anyhow::Error::new(e.without_url()),
            })
    }

    fn header_batch_cap(urls: &[String]) -> Option<usize> {
        crate::chains::header_batch_cap(urls)
    }

    fn inc_rpc(&self) {
        crate::metrics::METRICS.inc_rpc();
    }

    fn inc_rpc_method(&self, method: &str) {
        crate::metrics::METRICS.inc_rpc_method(method);
    }

    fn inc_rpc_methods(&self, method: &str, n: u64) {
        crate::metrics::METRICS.inc_rpc_methods(method, n);
    }

    fn observe_rpc(&self, url: &str, elapsed: Duration, failed: bool, retried: bool) {
        crate::metrics::METRICS.observe_rpc(
            &crate::metrics::endpoint_label(url),
            elapsed,
            failed,
            retried,
        );
    }
}

#[async_trait::async_trait]
impl Reply for HttpReply {
    fn status(&self) -> u16 {
        self.0.status().as_u16()
    }

    fn status_line(&self) -> String {
        self.0.status().to_string()
    }

    fn retry_after(&self) -> Option<String> {
        self.0
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
    }

    fn content_length(&self) -> Option<u64> {
        self.0.content_length()
    }

    async fn text(self) -> Result<String, TransportError> {
        self.0.text().await.map_err(read_error)
    }

    async fn json(self) -> Result<Value, TransportError> {
        self.0.json::<Value>().await.map_err(read_error)
    }

    async fn chunk(&mut self) -> Result<Option<bytes::Bytes>, TransportError> {
        self.0.chunk().await.map_err(read_error)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::sync::Arc;

    /// A one-endpoint fake JSON-RPC server on a loopback port. Returns `(url, handle)`; the caller
    /// aborts the handle when done. Real HTTP, so `RpcClient`'s actual request path is exercised -
    /// there is no way to fake a per-endpoint bug like a mixed-chain pool without it.
    async fn fake_rpc(chain_id: u64) -> (String, tokio::task::JoinHandle<()>) {
        use axum::{extract::State, routing::post, Json, Router};
        use serde_json::{json, Value};

        async fn handler(State(chain_id): State<u64>, Json(req): Json<Value>) -> Json<Value> {
            let method = req.get("method").and_then(|m| m.as_str()).unwrap_or("");
            let result = match method {
                "eth_chainId" => json!(format!("0x{chain_id:x}")),
                "eth_blockNumber" => json!(HEALTHY_TIP_HEX),
                _ => json!(null),
            };
            Json(json!({"jsonrpc": "2.0", "id": 1, "result": result}))
        }

        // Answer on ANY path, not just `/` - provider URLs carry the API key in the path
        // (`.../v3/<KEY>`), and a mock that 404s those would read as "endpoint down" and quietly
        // skip the very check under test.
        let app = Router::new()
            .route("/", post(handler))
            .route("/{*rest}", post(handler))
            .with_state(chain_id);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}/"), handle)
    }

    /// Cloudflare-fronted public RPCs refuse a request with no `User-Agent` (#3068). Every RPC
    /// request carries exactly `nuthatch/<version>` and nothing that names the operator.
    #[tokio::test]
    async fn every_rpc_request_sends_the_fixed_user_agent() {
        use axum::{http::HeaderMap, routing::post, Json, Router};
        use nuthatch_core::rpc::Transport;
        let seen = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let s2 = seen.clone();
        let app = Router::new().route(
            "/",
            post(move |h: HeaderMap| {
                let s2 = s2.clone();
                async move {
                    let ua = h.get("user-agent").and_then(|v| v.to_str().ok());
                    s2.lock().unwrap().push(ua.unwrap_or("<none>").to_string());
                    Json(serde_json::json!({"jsonrpc":"2.0","id":1,"result":"0x1"}))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let http = <super::Http as Transport>::build(std::time::Duration::from_secs(5)).unwrap();
        http.post(
            &format!("http://{addr}/"),
            &serde_json::json!({"method":"eth_blockNumber"}),
        )
        .await
        .map_err(|e| e.error)
        .unwrap();
        server.abort();
        assert_eq!(
            *seen.lock().unwrap(),
            vec![concat!("nuthatch/", env!("CARGO_PKG_VERSION")).to_string()]
        );
    }

    /// #3356: `http2_prior_knowledge` exists only when reqwest is built with its `http2` feature,
    /// so this fails to compile if Cargo.toml drops it. Without the explicit feature h2 is only
    /// there when a transitive dependency happens to enable it, so a dependency change could
    /// silently negotiate down to HTTP/1.1.
    #[test]
    fn reqwest_is_built_with_http2() {
        let _ = reqwest::Client::builder().http2_prior_knowledge();
    }

    /// An endpoint that answers every request with `body`.
    async fn canned_rpc(body: serde_json::Value) -> (String, tokio::task::JoinHandle<()>) {
        use axum::{routing::post, Json, Router};
        let app = Router::new().route(
            "/",
            post(move || {
                let body = body.clone();
                async move { Json(body) }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}/"), handle)
    }

    /// An `eth_getLogs` endpoint with no result cap: `n` logs in block 1, streamed without a
    /// `Content-Length`, so only reading the body can tell how large it is.
    async fn uncapped_logs_rpc(n: usize) -> (String, tokio::task::JoinHandle<()>) {
        use axum::{body::Body, routing::post, Router};
        const LOG: &str = r#"{"address":"0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48","topics":["0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"],"data":"0x","blockNumber":"0x1","transactionHash":"0x01","logIndex":"0x0"}"#;
        let app = Router::new().route(
            "/",
            post(move || async move {
                let parts = std::iter::once(r#"{"jsonrpc":"2.0","id":1,"result":["#.to_string())
                    .chain((0..n).map(|i| format!("{}{LOG}", if i == 0 { "" } else { "," })))
                    .chain(std::iter::once("]}".to_string()));
                Body::from_stream(futures::stream::iter(parts.map(Ok::<_, std::io::Error>)))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}/"), handle)
    }

    /// A node answering headers with `txs` transaction hashes each, recording each batch's width.
    async fn dense_header_rpc(
        txs: usize,
    ) -> (
        String,
        std::sync::Arc<std::sync::Mutex<Vec<usize>>>,
        tokio::task::JoinHandle<()>,
    ) {
        use axum::{routing::post, Json, Router};
        use serde_json::{json, Value};
        let widths = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = widths.clone();
        let app = Router::new().route(
            "/",
            post(move |Json(req): Json<Value>| {
                let seen = seen.clone();
                async move {
                    let items = req.as_array().cloned().unwrap_or_default();
                    seen.lock().unwrap().push(items.len());
                    let out: Vec<Value> = items
                        .iter()
                        .map(|it| {
                            let n =
                                super::parse_hex_u64(it["params"][0].as_str().unwrap()).unwrap();
                            let hashes: Vec<String> = (0..txs)
                                .map(|i| format!("0x{:064x}", (n << 32) + i as u64))
                                .collect();
                            json!({"jsonrpc": "2.0", "id": it["id"], "result": {
                                "number": format!("0x{n:x}"),
                                "timestamp": format!("0x{:x}", n * 12),
                                "transactions": hashes,
                            }})
                        })
                        .collect();
                    Json(Value::Array(out))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}/"), widths, handle)
    }

    /// #2227: a header batch past the body cap is narrowed rather than held whole, the width that
    /// fit is kept for the next window, and the endpoint is not cooled down for it.
    #[tokio::test]
    async fn a_header_batch_past_the_body_cap_narrows_and_remembers() {
        // About 6.9 KB a header, so nine fit under 64 KiB.
        let (a, widths, server) = dense_header_rpc(100).await;
        let (b, other, spare) = dense_header_rpc(100).await;
        let c = super::RpcClient::new(vec![a, b])
            .unwrap()
            .with_batch_body_cap(64 << 10);
        let first: Vec<u64> = (1..=200).collect();
        let got = c.block_timestamps(&first).await.unwrap();
        assert!(first.iter().all(|b| got[b] == b * 12));
        let learned = c.header_width.load(Ordering::Relaxed);
        assert!((2..=9).contains(&learned), "learned width {learned}");
        let mut sent = widths.lock().unwrap().clone();
        sent.extend(other.lock().unwrap().iter());
        // Asked once: neither retried at its width nor failed over to the other endpoint.
        assert_eq!(sent.iter().filter(|&&w| w == 200).count(), 1, "{sent:?}");

        widths.lock().unwrap().clear();
        other.lock().unwrap().clear();
        let next: Vec<u64> = (1_000..1_200).collect();
        let got = c.block_timestamps(&next).await.unwrap();
        server.abort();
        spare.abort();
        assert!(next.iter().all(|b| got[b] == b * 12));
        let mut sent = widths.lock().unwrap().clone();
        sent.extend(other.lock().unwrap().iter());
        assert!(sent.iter().all(|&w| w <= learned), "{sent:?}");
        assert_eq!(
            sent.len(),
            200usize.div_ceil(learned),
            "a refused batch: {sent:?}"
        );
    }

    /// A chunk past the remaining allowance is refused before it is copied, and the buffer never
    /// holds an allocation past the cap, however the chunks fall.
    #[test]
    fn a_capped_body_never_allocates_past_the_cap() {
        let cap = 1_000;
        let mut body = Vec::new();
        assert!(super::append_capped(&mut body, &[0; 1_001], cap).is_err());
        assert!(body.capacity() <= cap, "{}", body.capacity());
        for _ in 0..9 {
            super::append_capped(&mut body, &[0; 111], cap).unwrap();
            assert!(body.capacity() <= cap, "{}", body.capacity());
        }
        assert!(super::append_capped(&mut body, &[0; 2], cap).is_err());
        assert_eq!(body.len(), 999);
        assert!(body.capacity() <= cap, "{}", body.capacity());
    }

    /// The same over HTTP: a chunked response with no `Content-Length`, one chunk past the cap.
    #[tokio::test]
    async fn one_chunk_past_the_cap_without_a_length_is_refused() {
        use axum::{body::Body, routing::post, Router};
        let app = Router::new().route(
            "/",
            post(|| async {
                let filler = "0".repeat(200 << 10);
                let one = format!(r#"[{{"jsonrpc":"2.0","id":0,"result":"{filler}"}}]"#);
                Body::from_stream(futures::stream::iter([Ok::<_, std::io::Error>(one)]))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let c = super::RpcClient::new(vec![format!("http://{addr}/")])
            .unwrap()
            .with_batch_body_cap(64 << 10);
        let batch = serde_json::json!([{"jsonrpc": "2.0", "id": 0, "method": "eth_call"}]);
        let err = c
            .post_with_failover_capped(&batch, Some(c.batch_body_cap))
            .await
            .unwrap_err();
        server.abort();
        assert!(super::body_capped(&err), "{err:#}");
    }

    /// Address history's getLogs is capped the same way, at its own smaller cap, with an error its
    /// span narrowing reads as a range refusal, and one block past it is refused too.
    #[tokio::test]
    async fn address_history_getlogs_bodies_are_capped() {
        use crate::address_discovery::Rpc;
        let (url, server) = uncapped_logs_rpc(25_000).await;
        let client = super::RpcClient::new(vec![url]).unwrap();
        let ask = |from: &str, to: &str| serde_json::json!([{"fromBlock": from, "toBlock": to, "topics": []}]);
        let err = Rpc::call(&client, "eth_getLogs", ask("0x1", "0x2"))
            .await
            .unwrap_err();
        assert!(
            crate::address_discovery::range_shaped(&format!("{err:#}")),
            "{err:#}"
        );
        let one = Rpc::call(&client, "eth_getLogs", ask("0x1", "0x1")).await;
        server.abort();
        assert!(format!("{:#}", one.unwrap_err()).contains("body cap"));
    }

    /// #1788: a node with no result cap answers a multi-block range whole, however large. Past the
    /// body cap it is refused as too large, so the caller narrows; a single block cannot be narrowed
    /// and is read whole.
    #[tokio::test]
    async fn a_getlogs_body_past_the_cap_is_refused_as_too_large() {
        let t0 =
            vec!["0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef".to_string()];
        let (url, server) = uncapped_logs_rpc(2_000).await;
        let capped = super::RpcClient::new(vec![url.clone()])
            .unwrap()
            .with_logs_body_cap(64 << 10);
        let err = capped.get_logs(&[], &t0, 1, 2).await.unwrap_err();
        assert!(
            crate::chunker::is_result_too_large(&err),
            "a body past the cap must read as a cap: {err:#}"
        );
        assert!(capped.health[0].load(Ordering::Relaxed) <= super::now_millis());
        let one = capped.get_logs(&[], &t0, 1, 1).await.unwrap();
        assert_eq!(one.len(), 2_000, "a single block is read whole");
        let roomy = super::RpcClient::new(vec![url])
            .unwrap()
            .with_logs_body_cap(16 << 20);
        let all = roomy.get_logs(&[], &t0, 1, 2).await.unwrap();
        server.abort();
        assert_eq!(all.len(), 2_000, "a body under the cap is untouched");
    }

    /// #1494: a window checkpoint's hash and timestamp are one header, so one request.
    #[tokio::test]
    async fn a_block_record_is_one_request() {
        use serde_json::json;
        let (url, server) = canned_rpc(json!({
            "jsonrpc": "2.0", "id": 0,
            "result": {"number": "0x10", "hash": "0xabc", "timestamp": "0x6553f100"}
        }))
        .await;
        let c = super::RpcClient::new(vec![url]).unwrap();
        let got = c.block_record(16).await.unwrap();
        let requests = c.request_count();
        server.abort();
        assert_eq!(got, Some(("0xabc".to_string(), Some(0x6553f100))));
        assert_eq!(requests, 1);

        let (url, server) = canned_rpc(json!({"jsonrpc": "2.0", "id": 0, "result": null})).await;
        let got = super::RpcClient::new(vec![url])
            .unwrap()
            .block_record(16)
            .await
            .unwrap();
        server.abort();
        assert_eq!(got, None, "a block the node does not have has no record");
    }

    async fn two_calls_answered_with(
        body: serde_json::Value,
    ) -> anyhow::Result<Vec<Option<String>>> {
        let calls = vec![
            (
                "0x1111111111111111111111111111111111111111".to_string(),
                "0x12345678".to_string(),
            ),
            (
                "0x2222222222222222222222222222222222222222".to_string(),
                "0x12345678".to_string(),
            ),
        ];
        let (url, server) = canned_rpc(body).await;
        let out = super::RpcClient::new(vec![url])
            .unwrap()
            .eth_call_batch_at(&calls, 100)
            .await;
        server.abort();
        out
    }

    /// `None` is what a stored call row means by "reverted", so only an explicit revert may produce
    /// it. A pruned node's `missing trie node`, a per-item rate limit, or an id the provider left out
    /// is not a fact about the chain, and storing it as one writes the provider's failure into the
    /// dataset.
    #[tokio::test]
    async fn an_eth_call_the_provider_failed_is_an_error_not_a_stored_revert() {
        use serde_json::json;
        assert_eq!(
            two_calls_answered_with(json!([
                {"jsonrpc":"2.0","id":1,"error":{"code":3,"message":"execution reverted"}},
                {"jsonrpc":"2.0","id":0,"result":"0x0012"}
            ]))
            .await
            .unwrap(),
            vec![Some("0x0012".into()), None],
            "a revert and a value are both answers"
        );
        for body in [
            json!([
                {"jsonrpc":"2.0","id":0,"result":"0x"},
                {"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"missing trie node 1f2e (path )"}}
            ]),
            json!([
                {"jsonrpc":"2.0","id":0,"result":"0x"},
                {"jsonrpc":"2.0","id":1,"error":{"code":429,"message":"rate limit exceeded"}}
            ]),
            json!([{"jsonrpc":"2.0","id":0,"result":"0x"}]),
            json!({"jsonrpc":"2.0","id":0,"result":"0x"}),
        ] {
            assert!(
                two_calls_answered_with(body.clone()).await.is_err(),
                "stored as a revert: {body}"
            );
        }
    }

    #[test]
    fn call_batches_distinguish_reverts_from_provider_failures_and_missing_results() {
        use serde_json::json;
        assert_eq!(
            super::decode_call_batch(
                &json!([
                    {"id":1,"error":{"code":3,"message":"execution reverted: missing getter"}},
                    {"id":0,"result":"0x0012"}
                ]),
                2
            )
            .unwrap(),
            vec![Some("0x0012".into()), None]
        );
        // GraphOps, measured 2026-09-29: the upstream's code-3 revert, wrapped by its proxy.
        assert_eq!(
            super::decode_call_batch(
                &json!([
                    {"id":0,"error":{"code":-32603,"message":"gave up retrying on upstream-level after 1.89064678s: 3: execution reverted"}},
                    {"id":1,"error":{"code":-32603,"message":"gave up retrying on upstream-level after 2s: 3: execution reverted: missing getter"}}
                ]),
                2
            )
            .unwrap(),
            vec![None, None]
        );
        for response in [
            json!([]),
            json!({"result":"0x"}),
            json!([{"id":0,"result":null}]),
            json!([{"id":1,"result":"0x"}]),
            json!([{"id":0,"result":"0x"},{"id":0,"result":"0x"}]),
            json!([{"id":0,"result":"0xyz"}]),
            json!([{"id":0,"result":"0x1"}]),
            json!([{"id":0,"error":{"code":-32000,"message":"missing trie node"}}]),
            json!([{"id":0,"error":{"code":-32602,"message":"invalid block selector"}}]),
            json!([{"id":0,"error":{"code":-32603,"message":"gave up retrying on upstream-level after 2s: -32000: header not found"}}]),
            json!([{"id":0,"error":{"code":-32603,"message":"execution reverted"}}]),
            json!([{"id":0,"error":{"code":429,"message":"rate limit exceeded"}}]),
            json!([{"id":0,"result":"0x","error":{"code":3,"message":"execution reverted"}}]),
        ] {
            assert!(
                super::decode_call_batch(&response, 1).is_err(),
                "accepted {response}"
            );
        }
    }

    /// A provider that never answers within the deadline must read as a timeout, which address
    /// discovery narrows its span on, not as an unreachable endpoint (Gnosis `trace_filter`, 2026-10-10).
    #[tokio::test]
    async fn a_request_past_its_deadline_says_it_timed_out() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let _held = tokio::spawn(async move {
            let mut open = Vec::new();
            while let Ok((s, _)) = listener.accept().await {
                open.push(s);
            }
        });
        let client = super::RpcClient::with_timeout(
            vec![format!("http://127.0.0.1:{port}")],
            std::time::Duration::from_millis(200),
        )
        .unwrap();
        let error = client
            .post_one_for_test(&serde_json::json!({"method":"trace_filter"}))
            .await
            .unwrap_err();
        let text = format!("{error:#}");
        assert!(text.contains("timed out"), "{text}");
    }

    fn closed_port() -> u16 {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    }

    /// #2310: a pool that refuses every connection is named, redacted, once the deadline passes.
    #[tokio::test]
    async fn a_pool_that_refuses_every_connection_is_named_after_the_deadline() {
        let (a, b) = (closed_port(), closed_port());
        let client = super::RpcClient::new(vec![
            format!("http://127.0.0.1:{a}/v3/secret"),
            format!("http://user:pw@127.0.0.1:{b}"),
        ])
        .unwrap();
        let started = std::time::Instant::now();
        let text = format!(
            "{:#}",
            client
                .await_an_answer(std::time::Duration::from_millis(300))
                .await
                .unwrap_err()
        );
        assert!(started.elapsed() >= std::time::Duration::from_millis(300));
        assert!(
            text.contains(&format!("http://127.0.0.1:{a} ("))
                && text.contains(&format!("http://127.0.0.1:{b} ("))
                && !text.contains("secret")
                && !text.contains("pw"),
            "{text}"
        );
    }

    /// Accepting TCP and never answering is no answer either, and the deadline holds against a request
    /// timeout far longer than it.
    #[tokio::test]
    async fn a_pool_that_accepts_and_never_answers_is_named_after_the_deadline() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let _held = tokio::spawn(async move {
            let mut open = Vec::new();
            while let Ok((s, _)) = listener.accept().await {
                open.push(s);
            }
        });
        let client = super::RpcClient::new(vec![format!("http://127.0.0.1:{port}")]).unwrap();
        let started = std::time::Instant::now();
        let text = format!(
            "{:#}",
            client
                .await_an_answer(std::time::Duration::from_millis(300))
                .await
                .unwrap_err()
        );
        assert!(
            started.elapsed() < std::time::Duration::from_secs(2),
            "the 300ms deadline ran {:?}",
            started.elapsed()
        );
        assert!(
            text.contains(&format!("http://127.0.0.1:{port} (no answer within 300ms)")),
            "{text}"
        );
    }

    /// Any HTTP answer counts, an error status included: what it says is the caller's next question.
    #[tokio::test]
    async fn one_endpoint_answering_is_enough() {
        let (live, _h, _) = broken_rpc().await;
        let client =
            super::RpcClient::new(vec![format!("http://127.0.0.1:{}", closed_port()), live])
                .unwrap();
        client
            .await_an_answer(std::time::Duration::from_secs(5))
            .await
            .unwrap();
    }

    /// A provider key in the URL must not travel with a transport error into logs or stored text.
    #[tokio::test]
    async fn a_transport_error_does_not_carry_the_endpoint_url() {
        // Port 1, not a freed ephemeral port: a parallel test's mock server took one of those and
        // answered, and an unprivileged test cannot bind this one.
        let client = super::RpcClient::new(vec![
            "http://127.0.0.1:1/v3/SECRETKEY?k=SECRETKEY".to_string()
        ])
        .unwrap();
        let error = client
            .post_one_for_test(&serde_json::json!({"method":"eth_blockNumber"}))
            .await
            .unwrap_err();
        let text = format!("{error:#}");
        assert!(text.contains("transport error"), "{text}");
        assert!(!text.contains("SECRETKEY"), "{text}");
    }

    /// The block height the healthy mock reports, so a failover test can prove *which* endpoint
    /// answered rather than merely that something did.
    const HEALTHY_TIP_HEX: &str = "0x1234";
    const HEALTHY_TIP: u64 = 0x1234;

    /// An endpoint that is up but broken: HTTP 500 on everything. Distinct from an unbound port, so
    /// the test covers a *responding* bad endpoint rather than a refused connection.
    async fn broken_rpc() -> (String, tokio::task::JoinHandle<()>, Arc<AtomicU64>) {
        use axum::{extract::State, http::StatusCode, routing::post, Router};
        let hits = Arc::new(AtomicU64::new(0));
        async fn handler(State(hits): State<Arc<AtomicU64>>) -> StatusCode {
            hits.fetch_add(1, Ordering::Relaxed);
            StatusCode::INTERNAL_SERVER_ERROR
        }
        let app = Router::new()
            .route("/", post(handler))
            .route("/{*rest}", post(handler))
            .with_state(hits.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}/"), handle, hits)
    }

    /// An endpoint that rejects our credentials: HTTP 401 with the shape a real provider returns
    /// (measured against Alchemy, 2026-07-28). Distinct from `broken_rpc`'s 500 precisely because
    /// RFC-0028 says these two must **not** be treated the same.
    async fn unauthorized_rpc() -> (String, tokio::task::JoinHandle<()>) {
        use axum::{http::StatusCode, routing::post, Json, Router};
        use serde_json::json;
        async fn handler() -> (StatusCode, Json<serde_json::Value>) {
            (
                StatusCode::UNAUTHORIZED,
                Json(
                    json!({"jsonrpc":"2.0","id":1,"error":{"code":-32600,"message":"Must be authenticated!"}}),
                ),
            )
        }
        let app = Router::new()
            .route("/", post(handler))
            .route("/{*rest}", post(handler));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}/"), handle)
    }

    /// The measured Alchemy refusal for an oversized `eth_getLogs` (2026-07-28). Kept verbatim so the
    /// classifier is tested against a real provider's words rather than our paraphrase of them.
    const ALCHEMY_OVERSIZED: &str =
        "Log response size exceeded. You can make eth_getLogs requests \
         with up to a 10,000 block range and no limit on the response size, or you can request any \
         block range with a cap of 10K logs in the response. Based on your parameters and the \
         response size limit, this block range should work: [0x1000000, 0x1007fff]";

    #[test]
    fn a_provider_suggested_range_is_parsed_from_the_error_text() {
        assert_eq!(
            super::suggested_range(ALCHEMY_OVERSIZED),
            Some((0x1000000, 0x1007fff)),
            "the suggested range is the whole point - halving toward a number we were handed is waste"
        );
    }

    #[test]
    fn a_malformed_or_inverted_suggestion_is_ignored_rather_than_trusted() {
        // Provider prose, not a contract: anything we cannot read cleanly must fall back to halving.
        assert_eq!(super::suggested_range("no brackets here"), None);
        assert_eq!(super::suggested_range("try [0x10, notahex]"), None);
        assert_eq!(super::suggested_range("try [0x20, 0x10]"), None, "inverted");
        assert_eq!(
            super::suggested_range("try [100, 200]"),
            None,
            "not hex-prefixed"
        );
    }

    #[test]
    fn an_oversized_range_is_narrowable_and_carries_its_hint() {
        let err = serde_json::json!({"code": -32602, "message": ALCHEMY_OVERSIZED});
        assert_eq!(
            super::classify_rpc_error(&err),
            super::FailureClass::Narrowable {
                suggested: Some((0x1000000, 0x1007fff)),
                escalated_from_rate_limit: false,
            }
        );
    }

    /// The **measured** Alchemy body, verbatim from the run in RFC-0029 §2 that killed a backfill.
    /// Kept exact rather than paraphrased: RFC-0028's grounding convention is that a classifier test
    /// carries a response a provider actually sent, because the whole class of bug here is a shape we
    /// assumed rather than observed.
    const ALCHEMY_400_BODY: &str = r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"Log response size exceeded. You can make eth_getLogs requests with up to a 10,000 block range and no limit on the response size, or you can request any block range with a cap of 10K logs in the response. Based on your parameters and the response size limit, this block range should work: [0x1000000, 0x1007fff]"}}"#;

    /// **The RFC-0029 regression.** Alchemy signals an oversized range as HTTP 400, and 400 was not
    /// enumerated - so it fell through to `Transient`, the cap markers became unreachable, and a
    /// splittable window became five same-width retries and a dead backfill.
    #[test]
    fn an_http_400_carrying_cap_language_is_narrowable_not_transient() {
        let class = super::classify_status(400, ALCHEMY_400_BODY);
        assert!(
            matches!(class, super::FailureClass::Narrowable { .. }),
            "a 400 that says the response size was exceeded is a refusal to serve the range, not a \
             malformed request - got {class:?}"
        );
    }

    /// The exact response from the public free-plan run behind #801. It is a range cap even though
    /// it does not use any of the older "response size" wording, and must shrink rather than retry
    /// the same 81,920-block request forever.
    #[test]
    fn alchemy_free_plan_range_cap_is_narrowable() {
        let body = r#"{"message":"ranges over 10000 blocks are not supported on free plan"}"#;
        assert!(
            matches!(
                super::classify_status(400, body),
                super::FailureClass::Narrowable { .. }
            ),
            "the provider's explicit block-range cap must narrow"
        );
    }

    /// And the provider's own suggestion survives, which is the difference between halving blindly and
    /// asking for the range it just told us would work.
    #[test]
    fn the_suggested_range_survives_a_non_2xx() {
        assert_eq!(
            super::classify_status(
                400,
                r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"Log response size exceeded. You can make eth_getLogs requests with up to a 10,000 block range and no limit on the response size, or you can request any block range with a cap of 10K logs in the response. Based on your parameters and the response size limit, this block range should work: [0x1000000, 0x1007fff]"}}"#,
            ),
            super::FailureClass::Narrowable {
                suggested: Some((0x1000000, 0x1007fff)),
                escalated_from_rate_limit: false,
            }
        );
    }

    /// The narrowness matters. RFC-0029 §3b: "add 400 to the list" on its own would be the same mistake
    /// with a different number. A 400 that is genuinely a bad request must stay transient, or every
    /// malformed call would be answered by pointlessly splitting the range.
    #[test]
    fn an_http_400_without_cap_language_stays_transient() {
        assert_eq!(
            super::classify_status(
                400,
                r#"{"error":{"code":-32602,"message":"invalid argument 0: hex string without 0x prefix"}}"#
            ),
            super::FailureClass::Transient
        );
        assert_eq!(
            super::classify_status(400, ""),
            super::FailureClass::Transient
        );
    }

    /// A cap refusal arriving on *any* non-2xx must classify the same way. The bug was not "400 is
    /// special" - it was that the body stopped being read once the status was unhappy.
    #[test]
    fn cap_language_classifies_the_same_whatever_status_carries_it() {
        for status in [400, 413] {
            assert!(
                matches!(
                    super::classify_status(status, ALCHEMY_400_BODY),
                    super::FailureClass::Narrowable { .. }
                ),
                "HTTP {status} carrying cap language must be narrowable"
            );
        }
    }

    /// Monad's Ankr endpoint refuses an over-wide `eth_getLogs` at HTTP 200 with a message that
    /// matched nothing (RFC-0051 addendum, item 7), so the window would have been retried at the same
    /// width until the attempts ran out. QuickNode's shape is included so it classifies the same at
    /// any status, not only behind the 413 it happens to arrive with.
    /// Robinhood Chain's public endpoint (RFC-0050) refuses an over-wide `eth_getLogs` at HTTP 200
    /// with `-32000 "logs matched by query exceeds limit of 10000"`, measured 2026-09-04 on a
    /// 300,000-block address-filtered ask. It was already narrowable on the `logs matched by query`
    /// marker; this pins that the shape stays so, because the registry's 320-block window relies
    /// on the chunker narrowing from it on a busy token.
    #[test]
    fn robinhood_public_endpoint_cap_shape_is_narrowable() {
        let body = r#"{"code":-32000,"message":"logs matched by query exceeds limit of 10000"}"#;
        let err: serde_json::Value = serde_json::from_str(body).unwrap();
        assert!(
            matches!(
                super::classify_rpc_error(&err),
                super::FailureClass::Narrowable { .. }
            ),
            "{body} must be narrowable, not transient"
        );
        assert!(super::looks_like_cap(body));
    }

    #[test]
    fn monad_public_endpoint_cap_shapes_are_narrowable() {
        for body in [
            r#"{"code":-32603,"message":"response exceeds size limit"}"#,
            r#"{"code":-32614,"message":"eth_getLogs is limited to a 100 range"}"#,
        ] {
            let err: serde_json::Value = serde_json::from_str(body).unwrap();
            assert!(
                matches!(
                    super::classify_rpc_error(&err),
                    super::FailureClass::Narrowable { .. }
                ),
                "{body} must be narrowable, not transient"
            );
            assert!(
                super::looks_like_cap(body),
                "the text fallback must agree with the JSON-RPC classifier: {body}"
            );
        }
    }

    /// GraphOps' Arbitrum endpoint caps `eth_getLogs` at 25,000 blocks, measured 2026-09-29 with a
    /// 100,000-block ask. The cap itself is only in `data.details`, so the chunker has to halve to it.
    #[test]
    fn graphops_endpoint_cap_shape_is_narrowable() {
        let body = r#"{"code":-32012,"message":"getLogs request exceeded max allowed range","data":{"code":"ErrGetLogsExceededMaxAllowedRange","details":{"maxAllowedRange":25000,"requestRange":100001}}}"#;
        let err: serde_json::Value = serde_json::from_str(body).unwrap();
        assert!(
            matches!(
                super::classify_rpc_error(&err),
                super::FailureClass::Narrowable { .. }
            ),
            "{body} must be narrowable, not transient"
        );
        assert!(super::looks_like_cap(body));
    }

    /// `1rpc.io/bnb`, as S0 recorded it (#1941): the cap names a range, not "a 100 range".
    #[test]
    fn a_zero_to_fifty_blocks_range_cap_is_narrowable() {
        let body = r#"{"code":-32602,"message":"eth_getLogs is limited to 0 - 50 blocks range"}"#;
        let err: serde_json::Value = serde_json::from_str(body).unwrap();
        assert!(
            matches!(
                super::classify_rpc_error(&err),
                super::FailureClass::Narrowable { .. }
            ),
            "{body} must be narrowable, not transient"
        );
        assert!(super::looks_like_cap(body));
    }

    /// publicnode, measured on BSC and Polygon 2026-10-06: both refusals are about the filter's
    /// address list, so neither is a width to narrow nor a credential to cool down for.
    #[test]
    fn publicnode_address_refusals_are_about_the_filter() {
        for body in [
            r#"{"code":-32602,"message":"Request blocked"}"#,
            r#"{"code":-32701,"message":"Please specify an address in your request or, to remove restrictions, order a dedicated full node here: https://www.allnodes.com/bnb/host"}"#,
        ] {
            let err: serde_json::Value = serde_json::from_str(body).unwrap();
            assert_eq!(
                super::classify_rpc_error(&err),
                super::FailureClass::FilterRefused,
                "{body}"
            );
            assert!(!super::looks_like_cap(body), "{body} is not a range cap");
        }
    }

    /// publicnode answers anything about 10,000 blocks back with this, at HTTP 403.
    #[test]
    fn publicnode_archive_refusal_is_history_unavailable() {
        let body = r#"{"code":-32602,"message":"Archive requests require a personal token. Get one at: https://www.allnodes.com/publicnode"}"#;
        let err: serde_json::Value = serde_json::from_str(body).unwrap();
        assert_eq!(
            super::classify_rpc_error(&err),
            super::FailureClass::HistoryUnavailable
        );
    }

    /// An endpoint that refuses a getLogs naming ten or more addresses with publicnode's 403, and
    /// otherwise answers one log per address it was asked for, newest address first.
    async fn address_capped_rpc(
        asked: Arc<std::sync::Mutex<Vec<usize>>>,
    ) -> (String, tokio::task::JoinHandle<()>) {
        use axum::{http::StatusCode, routing::post, Json, Router};
        use serde_json::{json, Value};
        let app = Router::new().route(
            "/",
            post(move |Json(req): Json<Value>| {
                let asked = asked.clone();
                async move {
                    let addrs: Vec<String> = req["params"][0]["address"]
                        .as_array()
                        .map(|a| a.iter().map(|v| v.as_str().unwrap().to_string()).collect())
                        .unwrap_or_default();
                    asked.lock().unwrap().push(addrs.len());
                    if addrs.len() >= 10 {
                        return (
                            StatusCode::FORBIDDEN,
                            Json(json!({"jsonrpc":"2.0","id":1,
                                "error":{"code":-32602,"message":"Request blocked"}})),
                        );
                    }
                    let logs: Vec<Value> = addrs
                        .iter()
                        .rev()
                        .map(|a| {
                            let n = u64::from_str_radix(&a[2..], 16).unwrap();
                            json!({"address": a, "topics": [], "data": "0x",
                                "blockNumber": format!("0x{:x}", 100 + n % 3),
                                "transactionHash": "0x01",
                                "logIndex": format!("0x{n:x}")})
                        })
                        .collect();
                    (
                        StatusCode::OK,
                        Json(json!({"jsonrpc":"2.0","id":1,"result": logs})),
                    )
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}/"), handle)
    }

    /// Arc testnet's public RPC: more than 10 topic0 values refused at any width, one block included.
    async fn topic_capped_rpc(
        asked: Arc<std::sync::Mutex<Vec<usize>>>,
        max_topics: usize,
        logs_per_topic: u64,
    ) -> (String, tokio::task::JoinHandle<()>) {
        use axum::{routing::post, Json, Router};
        use serde_json::{json, Value};
        let app = Router::new().route(
            "/",
            post(move |Json(req): Json<Value>| {
                let asked = asked.clone();
                async move {
                    let topics: Vec<String> = req["params"][0]["topics"][0]
                        .as_array()
                        .map(|a| a.iter().map(|v| v.as_str().unwrap().to_string()).collect())
                        .unwrap_or_default();
                    asked.lock().unwrap().push(topics.len());
                    if topics.len() > max_topics {
                        return Json(json!({"jsonrpc":"2.0","id":1,
                            "error":{"code":-32012,"message":"requested range too large"}}));
                    }
                    let at = req["params"][0]["fromBlock"]
                        .as_str()
                        .unwrap_or("0x64")
                        .to_string();
                    let logs: Vec<Value> = topics
                        .iter()
                        .rev()
                        .flat_map(|t| {
                            let at = at.clone();
                            let n = u64::from_str_radix(&t[2..], 16).unwrap();
                            (0..logs_per_topic).map(move |k| {
                                json!({"address": "0x01", "topics": [t], "data": "0x",
                                    "blockNumber": at, "transactionHash": "0x01",
                                    "logIndex": format!("0x{:x}", n * logs_per_topic + k)})
                            })
                        })
                        .collect();
                    Json(json!({"jsonrpc":"2.0","id":1,"result": logs}))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}/"), handle)
    }

    /// #2992: a nest of 17 events against an endpoint that takes 10 topics. The one-block refusal is
    /// about the topic list, so the list is split and the size remembered, rather than the block
    /// being reported as over the result cap.
    #[tokio::test]
    async fn a_one_block_getlogs_refused_for_its_topic_count_is_split_and_remembered() {
        let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (url, server) = topic_capped_rpc(asked.clone(), 10, 1).await;
        let c = super::RpcClient::new(vec![url]).unwrap();
        let topics: Vec<String> = (1..=17u64).map(|i| format!("0x{i:064x}")).collect();

        let logs = c
            .get_logs(&["0x01".into()], &topics, 100, 100)
            .await
            .unwrap();
        assert_eq!(logs.len(), 17, "every topic answered once");
        let idx: Vec<u64> = logs.iter().map(|l| l.log_index).collect();
        assert_eq!(
            idx,
            (1..=17).collect::<Vec<_>>(),
            "merged groups in chain order"
        );
        assert_eq!(asked.lock().unwrap().clone(), vec![17, 9, 8]);

        asked.lock().unwrap().clear();
        c.get_logs(&["0x01".into()], &topics, 101, 101)
            .await
            .unwrap();
        server.abort();
        assert_eq!(
            asked.lock().unwrap().clone(),
            vec![9, 8],
            "the next call starts at the group size that worked"
        );
    }

    /// A dense block refused for its size reads like a topic cap; it is split for the request in
    /// hand, but the pool keeps asking with the whole list, or every nest on it would pay.
    #[tokio::test]
    async fn a_dense_block_split_by_topic_does_not_lower_the_pools_topic_cap() {
        let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (url, server) = topic_capped_rpc(asked.clone(), 1, 1_500).await;
        let c = super::RpcClient::new(vec![url]).unwrap();
        let topics: Vec<String> = (1..=2u64).map(|i| format!("0x{i:064x}")).collect();

        let logs = c
            .get_logs(&["0x01".into()], &topics, 100, 100)
            .await
            .unwrap();
        assert_eq!(logs.len(), 3_000);
        assert_eq!(asked.lock().unwrap().clone(), vec![2, 1, 1]);

        asked.lock().unwrap().clear();
        c.get_logs(&["0x01".into()], &topics, 101, 101)
            .await
            .unwrap();
        server.abort();
        assert_eq!(
            asked.lock().unwrap().clone(),
            vec![2, 1, 1],
            "a size refusal is not remembered as a topic cap"
        );
    }

    /// #1941: BetSwirl names 34 contracts, and the BSC preset refuses ten or more in one getLogs.
    /// The list is split into groups the endpoint takes, the group size is remembered, and the
    /// endpoint is not cooled down as if its credentials had been refused.
    #[tokio::test]
    async fn a_getlogs_refused_for_its_address_count_is_split_and_remembered() {
        let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (url, server) = address_capped_rpc(asked.clone()).await;
        let c = super::RpcClient::new(vec![url]).unwrap();
        let addrs: Vec<String> = (1..=34u64).map(|i| format!("0x{i:040x}")).collect();

        let logs = c.get_logs(&addrs, &[], 100, 102).await.unwrap();
        assert_eq!(logs.len(), 34, "every address answered once");
        let keys: Vec<(u64, u64)> = logs.iter().map(|l| (l.block_number, l.log_index)).collect();
        let mut sorted = keys.clone();
        sorted.sort();
        assert_eq!(keys, sorted, "merged groups come back in chain order");
        let first = asked.lock().unwrap().clone();
        assert_eq!(first, vec![34, 17, 9, 9, 9, 7]);
        assert!(
            c.health[0].load(Ordering::Relaxed)
                <= super::now_millis() + super::ENDPOINT_COOLDOWN_MS,
            "an address-count refusal must not earn the credentials cooldown"
        );

        asked.lock().unwrap().clear();
        c.get_logs(&addrs, &[], 100, 102).await.unwrap();
        server.abort();
        assert_eq!(
            asked.lock().unwrap().clone(),
            vec![9, 9, 9, 7],
            "the next call starts at the group size that worked"
        );
    }

    /// Like [`address_capped_rpc`], refusing `refuse_from` or more addresses and answering after
    /// `delay`, while counting requests and the most that were ever in flight at once.
    async fn slow_capped_rpc(
        refuse_from: Arc<AtomicUsize>,
        delay: std::time::Duration,
        requests: Arc<AtomicUsize>,
        peak: Arc<AtomicUsize>,
    ) -> (String, tokio::task::JoinHandle<()>) {
        use axum::{http::StatusCode, routing::post, Json, Router};
        use serde_json::{json, Value};
        let live = Arc::new(AtomicUsize::new(0));
        let app = Router::new().route(
            "/",
            post(move |Json(req): Json<Value>| {
                let (requests, peak, live) = (requests.clone(), peak.clone(), live.clone());
                let refuse_from = refuse_from.clone();
                async move {
                    requests.fetch_add(1, Ordering::SeqCst);
                    let now = live.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(now, Ordering::SeqCst);
                    tokio::time::sleep(delay).await;
                    live.fetch_sub(1, Ordering::SeqCst);
                    let addrs: Vec<String> = req["params"][0]["address"]
                        .as_array()
                        .map(|a| a.iter().map(|v| v.as_str().unwrap().to_string()).collect())
                        .unwrap_or_default();
                    if addrs.len() >= refuse_from.load(Ordering::SeqCst) {
                        return (
                            StatusCode::FORBIDDEN,
                            Json(json!({"jsonrpc":"2.0","id":1,
                                "error":{"code":-32602,"message":"Request blocked"}})),
                        );
                    }
                    // Newest address first, so a merge that forgets to sort is caught.
                    let logs: Vec<Value> = addrs
                        .iter()
                        .rev()
                        .map(|a| {
                            let n = u64::from_str_radix(&a[2..], 16).unwrap();
                            json!({"address": a, "topics": [], "data": "0x",
                                "blockNumber": format!("0x{:x}", 100 + n % 3),
                                "transactionHash": "0x01",
                                "logIndex": format!("0x{n:x}")})
                        })
                        .collect();
                    (
                        StatusCode::OK,
                        Json(json!({"jsonrpc":"2.0","id":1,"result": logs})),
                    )
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}/"), handle)
    }

    /// #3066: many children behind an endpoint that takes ten addresses a request. Asked in parallel
    /// the answer is exactly the one-at-a-time answer, at the same request count, with no more in
    /// flight than asked for - whether the cap is already known or is learned during the call.
    #[tokio::test]
    async fn address_groups_asked_in_parallel_answer_as_one_at_a_time_does() {
        let addrs: Vec<String> = (1..=95u64).map(|i| format!("0x{i:040x}")).collect();
        let delay = std::time::Duration::from_millis(40);
        for learn in [false, true] {
            let mut runs = Vec::new();
            for fanout in [1usize, 4] {
                let (requests, peak) =
                    (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
                let (url, server) = slow_capped_rpc(
                    Arc::new(AtomicUsize::new(10)),
                    delay,
                    requests.clone(),
                    peak.clone(),
                )
                .await;
                let c = super::RpcClient::new(vec![url]).unwrap();
                c.set_log_group_fanout(fanout);
                if !learn {
                    c.get_logs(&addrs[..12], &[], 100, 102).await.unwrap();
                }
                requests.store(0, Ordering::SeqCst);
                peak.store(0, Ordering::SeqCst);
                let t = std::time::Instant::now();
                let logs = c.get_logs(&addrs, &[], 100, 102).await.unwrap();
                let took = t.elapsed();
                server.abort();
                assert!(
                    peak.load(Ordering::SeqCst) <= fanout,
                    "bounded by the fanout"
                );
                eprintln!(
                    "95 addresses, cap learned during call: {learn}, fanout {fanout}: {} requests, \
                     peak {} in flight, {took:?}",
                    requests.load(Ordering::SeqCst),
                    peak.load(Ordering::SeqCst)
                );
                let keys: Vec<_> = logs
                    .iter()
                    .map(|l| (l.block_number, l.log_index, l.address.clone()))
                    .collect();
                runs.push((
                    keys,
                    took,
                    peak.load(Ordering::SeqCst),
                    requests.load(Ordering::SeqCst),
                ));
            }
            assert_eq!(runs[0].0.len(), 95);
            assert_eq!(runs[0].0, runs[1].0, "same rows, same order");
            if !learn {
                assert_eq!(
                    runs[0].3, runs[1].3,
                    "no extra requests once the cap is known"
                );
                assert!(runs[1].2 > 1, "groups really overlapped");
                assert!(runs[1].1 < runs[0].1, "and the call is faster for it");
            }
        }
    }

    /// An endpoint that never takes an address list still works with the groups asked in parallel:
    /// the refusals narrow the width to one address, and the rows are the sequential rows.
    #[tokio::test]
    async fn an_endpoint_refusing_address_lists_still_works_in_parallel() {
        let addrs: Vec<String> = (1..=7u64).map(|i| format!("0x{i:040x}")).collect();
        let mut runs = Vec::new();
        for fanout in [1usize, 3] {
            let (requests, peak) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
            let (url, server) = slow_capped_rpc(
                Arc::new(AtomicUsize::new(2)),
                std::time::Duration::from_millis(5),
                requests,
                peak,
            )
            .await;
            let c = super::RpcClient::new(vec![url]).unwrap();
            c.set_log_group_fanout(fanout);
            let logs = c.get_logs(&addrs, &[], 100, 102).await.unwrap();
            server.abort();
            runs.push(
                logs.iter()
                    .map(|l| (l.block_number, l.log_index))
                    .collect::<Vec<_>>(),
            );
        }
        assert_eq!(runs[0].len(), 7);
        assert_eq!(runs[0], runs[1]);
    }

    /// A cap that tightens after it was learned: the groups already answered are kept, only the
    /// rest is asked again, and the rows are the one-at-a-time rows.
    #[tokio::test]
    async fn a_cap_that_tightens_mid_list_keeps_the_groups_already_answered() {
        let addrs: Vec<String> = (1..=60u64).map(|i| format!("0x{i:040x}")).collect();
        let mut runs = Vec::new();
        for fanout in [1usize, 2] {
            let (requests, peak) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
            let refuse = Arc::new(AtomicUsize::new(10));
            let (url, server) = slow_capped_rpc(
                refuse.clone(),
                std::time::Duration::from_millis(5),
                requests.clone(),
                peak,
            )
            .await;
            let c = super::RpcClient::new(vec![url]).unwrap();
            c.set_log_group_fanout(fanout);
            c.get_logs(&addrs[..12], &[], 100, 102).await.unwrap(); // learns a cap of 6
            refuse.store(4, Ordering::SeqCst); // the endpoint now takes at most 3
            requests.store(0, Ordering::SeqCst);
            let logs = c.get_logs(&addrs, &[], 100, 102).await.unwrap();
            server.abort();
            runs.push((
                logs.iter()
                    .map(|l| (l.block_number, l.log_index))
                    .collect::<Vec<_>>(),
                requests.load(Ordering::SeqCst),
            ));
        }
        assert_eq!(runs[0].0.len(), 60);
        assert_eq!(runs[0].0, runs[1].0);
        assert!(
            runs[1].1 <= runs[0].1 + 3,
            "answered groups are not asked again: {} requests parallel, {} sequential",
            runs[1].1,
            runs[0].1
        );
    }

    /// **The guard that makes the timestamp cache sound at all** (RFC-0029 §6d).
    ///
    /// A block *number* is not a block identity. After a reorg the block at a given height is a
    /// different block with a different timestamp, and `block_timestamp` is a sealed column feeding the
    /// segment's content address - so a stale entry would seal a value that re-executing against the
    /// canonical chain could not reproduce. The RFC proposes the cache without noting this; without
    /// the invalidation it is a determinism bug rather than an optimisation.
    #[test]
    fn a_reorg_forgets_cached_timestamps_above_the_fork_and_keeps_the_rest() {
        let c = super::RpcClient::new(vec!["https://example.invalid".into()]).unwrap();
        {
            let mut cache = c.timestamps.lock().unwrap();
            for b in 98..=103u64 {
                cache.insert(b, 1_700_000_000 + b);
            }
        }
        c.forget_timestamps_above(100);
        let cache = c.timestamps.lock().unwrap();
        // Blocks at or below the ancestor are common to both chains - that is what makes it the
        // ancestor - so they stay.
        for b in 98..=100u64 {
            assert!(
                cache.contains_key(&b),
                "block {b} is at/below the fork and must be kept"
            );
        }
        // Everything above was replaced by the reorg.
        for b in 101..=103u64 {
            assert!(
                !cache.contains_key(&b),
                "block {b} is above the fork and must be forgotten"
            );
        }
    }

    /// The bound is enforced, not merely declared. Unbounded growth over a long backfill would trade an
    /// RPC saving for an RSS breach, and the per-cursor budget is a non-negotiable.
    #[test]
    fn the_timestamp_cache_stops_growing() {
        let c = super::RpcClient::new(vec!["https://example.invalid".into()]).unwrap();
        {
            let mut cache = c.timestamps.lock().unwrap();
            for b in 0..super::TIMESTAMP_CACHE_MAX as u64 {
                cache.insert(b, b);
            }
            assert_eq!(cache.len(), super::TIMESTAMP_CACHE_MAX);
        }
        // The next population past the ceiling clears rather than growing without limit.
        c.forget_timestamps_above(u64::MAX);
        let cache = c.timestamps.lock().unwrap();
        assert!(
            cache.len() <= super::TIMESTAMP_CACHE_MAX,
            "the cache must never exceed its ceiling"
        );
    }

    /// #1570: a pool holding `arb1.arbitrum.io`, as primary or fallback, sends header batches of ten,
    /// which it takes; anything else keeps the full width.
    #[test]
    fn a_pool_with_arb1_sends_header_batches_it_takes() {
        let arb1 = "https://arb1.arbitrum.io/rpc".to_string();
        let keyed = "https://arb-mainnet.g.alchemy.com/v2/k".to_string();
        assert_eq!(
            RpcClient::new(vec![arb1.clone()])
                .unwrap()
                .header_width
                .into_inner(),
            10
        );
        assert_eq!(
            RpcClient::with_fallbacks(vec![keyed.clone()], vec![arb1])
                .unwrap()
                .header_width
                .into_inner(),
            10
        );
        assert_eq!(
            RpcClient::new(vec![keyed])
                .unwrap()
                .header_width
                .into_inner(),
            super::MAX_TIMESTAMP_BATCH
        );
    }

    /// And sent at that width, an endpoint shaped like `arb1` (429 above ten headers, 403 above a
    /// hundred) answers every one; a throttle is still not narrowed, so it costs one refusal per
    /// attempt rather than a cascade (#1297).
    #[tokio::test]
    async fn header_batches_go_out_at_the_capped_width() {
        use axum::{http::StatusCode, response::IntoResponse, routing::post, Json, Router};
        use serde_json::{json, Value};
        use std::sync::{Arc, Mutex};

        async fn serve(throttle_all: bool) -> (String, Arc<Mutex<Vec<usize>>>) {
            let seen: Arc<Mutex<Vec<usize>>> = Arc::default();
            let log = seen.clone();
            let app = Router::new().route(
                "/",
                post(move |Json(req): Json<Value>| {
                    let log = log.clone();
                    async move {
                        let items = match &req {
                            Value::Array(items) => items.clone(),
                            item => vec![item.clone()],
                        };
                        log.lock().unwrap().push(items.len());
                        if throttle_all || items.len() > 10 {
                            let code = if items.len() > 100 && !throttle_all {
                                StatusCode::FORBIDDEN
                            } else {
                                StatusCode::TOO_MANY_REQUESTS
                            };
                            return (code, "{\"error\":\"refused\"}").into_response();
                        }
                        let answer = |item: &Value| {
                            let b = u64::from_str_radix(
                                item["params"][0].as_str().unwrap().trim_start_matches("0x"),
                                16,
                            )
                            .unwrap();
                            json!({"jsonrpc":"2.0","id":item["id"],
                                   "result":{"number":format!("0x{b:x}"),"timestamp":format!("0x{:x}", b * 10)}})
                        };
                        Json(Value::Array(items.iter().map(answer).collect())).into_response()
                    }
                }),
            );
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = l.local_addr().unwrap();
            tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
            (format!("http://{addr}"), seen)
        }

        let (url, seen) = serve(false).await;
        let mut c = RpcClient::new(vec![url]).unwrap();
        c.header_width = std::sync::atomic::AtomicUsize::new(10);
        let blocks: Vec<u64> = (1_000..1_300).collect();
        let got = c
            .block_timestamps(&blocks)
            .await
            .expect("batches the endpoint takes");
        assert!(blocks.iter().all(|b| got[b] == b * 10));
        let sent = seen.lock().unwrap().clone();
        assert!(sent.iter().all(|&n| n <= 10), "{sent:?}");
        // The header and block-body path chunks separately, and at the same width (astra on #1586).
        seen.lock().unwrap().clear();
        let more: Vec<u64> = (2_000..2_300).collect();
        let headers = c
            .block_headers(&more)
            .await
            .expect("headers at the capped width");
        assert_eq!(headers.len(), 300);
        let sent = seen.lock().unwrap().clone();
        assert!(sent.iter().all(|&n| n <= 10), "{sent:?}");

        let (url, seen) = serve(true).await;
        let mut c = RpcClient::new(vec![url]).unwrap();
        c.header_width = std::sync::atomic::AtomicUsize::new(10);
        // Recorded rather than slept: the endpoint rests a full cooldown after each 429 (#1853).
        super::RETRY_PAUSES
            .scope(std::cell::RefCell::new(Vec::new()), async {
                assert!(c.block_timestamps(&[1, 2, 3, 4]).await.is_err());
            })
            .await;
        let sent = seen.lock().unwrap().clone();
        assert!(
            sent.iter().all(|&n| n == 4),
            "a throttle was narrowed: {sent:?}"
        );
    }

    /// A header leaves the batch holding its transaction count, not the hashes (#2309), and a block
    /// body keeps its transactions.
    #[tokio::test]
    async fn a_fetched_header_keeps_its_transaction_count_not_the_hashes() {
        use axum::{routing::post, Json, Router};
        use serde_json::{json, Value};

        let app = Router::new().route(
            "/",
            post(|Json(req): Json<Value>| async move {
                let answer = |item: &Value| {
                    json!({"jsonrpc":"2.0","id":item["id"],"result":{
                        "number":item["params"][0],"hash":format!("0x{:064x}", 7),"timestamp":"0x64",
                        "transactions":["0x01","0x02","0x03"]}})
                };
                Json(match &req {
                    Value::Array(items) => Value::Array(items.iter().map(answer).collect()),
                    item => answer(item),
                })
            }),
        );
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
        let c = RpcClient::new(vec![format!("http://{addr}")]).unwrap();

        let headers = c.block_headers(&[5, 6]).await.unwrap();
        for h in headers.values() {
            assert!(h.get("transactions").is_none(), "hashes held: {h}");
            let row = crate::registry::block_row(5, h, true, false).unwrap();
            let count = row.params.iter().find(|(k, _)| k == "transaction_count");
            assert_eq!(
                count.map(|(_, v)| v.clone()),
                Some(crate::registry::Value::U64(3))
            );
        }
        let bodies = c.block_bodies(&[5]).await.unwrap();
        assert_eq!(bodies[&5]["transactions"].as_array().map(Vec::len), Some(3));
    }

    /// The timestamp a window is checked against is the header's, not one cached by height (#2678).
    #[tokio::test]
    async fn a_block_record_takes_its_timestamp_from_the_header_not_the_cache() {
        use axum::{routing::post, Json, Router};
        use serde_json::{json, Value};
        use std::sync::atomic::{AtomicU64, Ordering};

        static STAMP: AtomicU64 = AtomicU64::new(7);
        let app = Router::new().route(
            "/",
            post(|Json(req): Json<Value>| async move {
                let answer = |item: &Value| {
                    let ts = STAMP.fetch_add(1, Ordering::SeqCst);
                    json!({"jsonrpc":"2.0","id":item["id"],"result":{
                        "number":item["params"][0],"hash":"0xaa","timestamp":format!("0x{ts:x}")}})
                };
                Json(match &req {
                    Value::Array(items) => Value::Array(items.iter().map(answer).collect()),
                    item => answer(item),
                })
            }),
        );
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
        let c = RpcClient::new(vec![format!("http://{addr}")]).unwrap();

        assert_eq!(c.block_timestamps(&[5]).await.unwrap()[&5], 7);
        let records = crate::source::Source::block_records(&c, &[5])
            .await
            .unwrap();
        assert_eq!(records[&5], ("0xaa".to_string(), Some(8)));
        assert_eq!(c.block_timestamps(&[5]).await.unwrap()[&5], 7);
    }

    #[tokio::test]
    async fn timestamps_carried_on_logs_cost_no_header_calls() {
        use axum::{routing::post, Json, Router};
        use serde_json::{json, Value};
        use std::collections::HashMap;
        use std::sync::atomic::{AtomicUsize, Ordering};

        static HEADERS: AtomicUsize = AtomicUsize::new(0);
        HEADERS.store(0, Ordering::SeqCst);
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let log = |block: u64, ts: Option<u64>, removed: bool| {
            let mut v = json!({"address":"0xaa","topics":["0x01"],"data":"0x",
                "blockNumber":format!("0x{block:x}"),"blockHash":"0xbh","transactionHash":"0xtx",
                "logIndex":"0x0","removed":removed});
            if let Some(ts) = ts {
                v["blockTimestamp"] = json!(format!("0x{ts:x}"));
            }
            v
        };
        let logs = json!([
            log(10, Some(1_000), false),
            log(11, Some(1_012), false),
            log(12, None, false),
            log(13, Some(9_999), true),
            log(14, Some(0), false),
        ]);
        let app = Router::new().route(
            "/",
            post(move |Json(req): Json<Value>| {
                let logs = logs.clone();
                async move {
                    let one = |item: &Value| {
                        if item["method"] == "eth_getLogs" {
                            json!({"jsonrpc":"2.0","id":item["id"],"result":logs})
                        } else {
                            HEADERS.fetch_add(1, Ordering::SeqCst);
                            json!({"jsonrpc":"2.0","id":item["id"],"result":{"timestamp":"0x7"}})
                        }
                    };
                    match req {
                        Value::Array(items) => Json(Value::Array(items.iter().map(one).collect())),
                        item => Json(one(&item)),
                    }
                }
            }),
        );
        let server = tokio::spawn(async move { axum::serve(l, app).await.unwrap() });

        let c = RpcClient::new(vec![format!("http://{addr}")]).unwrap();
        c.get_logs(&[], &["0x01".into()], 10, 14).await.unwrap();
        let got = c.block_timestamps(&[10, 11]).await.unwrap();
        assert_eq!(got, HashMap::from([(10, 1_000), (11, 1_012)]));
        assert_eq!(
            HEADERS.load(Ordering::SeqCst),
            0,
            "the logs already said when"
        );

        // A log without the field, a removed one, and one saying 0x0 still go to the header.
        let got = c.block_timestamps(&[12, 13, 14]).await.unwrap();
        server.abort();
        assert_eq!(got, HashMap::from([(12, 7), (13, 7), (14, 7)]));
        assert_eq!(HEADERS.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn an_auth_rejection_is_terminal_however_it_arrives() {
        // Over HTTP status…
        assert_eq!(
            super::classify_status(401, ""),
            super::FailureClass::Terminal
        );
        assert_eq!(
            super::classify_status(403, ""),
            super::FailureClass::Terminal
        );
        // …and as a JSON-RPC error on an HTTP 200, which is how several providers do it.
        let err = serde_json::json!({"code": -32600, "message": "Must be authenticated!"});
        assert_eq!(
            super::classify_rpc_error(&err),
            super::FailureClass::Terminal
        );
    }

    /// RFC-0028 §3f. Measured: `arbitrum-one-rpc.publicnode.com` answers an archive-range request with
    /// `403 "Archive requests require a personal token"` while serving recent blocks perfectly well.
    /// Treating that like a bad API key would sideline a good tip source for five minutes over one deep
    /// query - the refusal is about the *request*, not the credentials.
    #[test]
    fn a_capability_403_is_transient_but_a_credentials_403_is_terminal() {
        assert_eq!(
            super::classify_status(403, "Archive requests require a personal token"),
            super::FailureClass::Transient,
            "an archive-tier refusal must not sideline an endpoint that still serves the tip"
        );
        assert_eq!(
            super::classify_status(403, "ETH_MAINNET is not enabled for this app"),
            super::FailureClass::Transient
        );
        // No capability language: this is about us, and stays terminal.
        assert_eq!(
            super::classify_status(403, "Forbidden"),
            super::FailureClass::Terminal
        );
        assert_eq!(
            super::classify_status(401, "Must be authenticated!"),
            super::FailureClass::Terminal
        );
    }

    /// RFC-0028 §3d: one endpoint rate-limiting says we asked too often; *every* endpoint
    /// rate-limiting the same request says something about the request.
    #[test]
    fn a_pool_wide_rate_limit_escalates_but_a_lone_one_does_not() {
        let err = || anyhow::anyhow!("HTTP 429");
        // Every attempt rate-limited, more than one endpoint → narrowable.
        let escalated = super::escalate_pool_wide_rate_limit(err(), 3, 3);
        assert!(matches!(
            super::class_of(&escalated),
            Some(super::FailureClass::Narrowable { .. })
        ));
        // A single-endpoint pool: "every endpoint" is one endpoint, which is far more likely pacing.
        assert!(super::class_of(&super::escalate_pool_wide_rate_limit(err(), 1, 1)).is_none());
        // Mixed failures are not evidence about the request.
        assert!(super::class_of(&super::escalate_pool_wide_rate_limit(err(), 3, 2)).is_none());
    }

    /// The classification must survive `.with_context(…)`, which callers add as an error travels up
    /// (`getLogs 100..=200` and friends). Checking only the outermost error would lose it silently the
    /// moment anyone added context - a bug that passes every unit test and fails in production.
    #[test]
    fn the_classification_survives_added_context() {
        use anyhow::Context;
        let e = anyhow::Error::new(super::ClassifiedError {
            class: super::FailureClass::Terminal,
            detail: "HTTP 401".into(),
        });
        let wrapped: anyhow::Error = Err::<(), _>(e)
            .context("getLogs 100..=200")
            .context("backfilling window")
            .unwrap_err();
        assert_eq!(
            super::class_of(&wrapped),
            Some(super::FailureClass::Terminal),
            "two layers of context must not hide the classification"
        );
    }

    #[test]
    fn a_rate_limit_is_transient_not_narrowable() {
        // 429 means "too often", not "too much", so it must never narrow the window on its own.
        // Slice 3 gave it a distinct variant: `RateLimited` behaves as transient (fail over, retry at
        // the same width) and exists only so a *pool-wide* 429 can escalate - see
        // `a_pool_wide_rate_limit_escalates_but_a_lone_one_does_not`. The invariant this test protects
        // is unchanged: a lone 429 is not narrowable.
        assert_eq!(
            super::classify_status(429, ""),
            super::FailureClass::RateLimited { retry_after: None }
        );
        assert!(!matches!(
            super::classify_status(429, ""),
            super::FailureClass::Narrowable { .. }
        ));
        assert_eq!(
            super::classify_status(503, ""),
            super::FailureClass::Transient
        );
    }

    /// RFC-0028 §3: an endpoint that rejects our credentials must not be retried on the ordinary
    /// 30s rhythm. This is the livepeer incident in miniature - a 403 endpoint retried indefinitely.
    #[tokio::test]
    async fn a_rejecting_endpoint_gets_the_long_cooldown_and_a_healthy_one_still_answers() {
        let (bad, bad_h) = unauthorized_rpc().await;
        let (good, good_h) = fake_rpc(1).await;
        let client = RpcClient::new(vec![bad, good]).unwrap();

        let tip = client
            .block_number()
            .await
            .expect("must recover via the healthy endpoint");
        assert_eq!(tip, HEALTHY_TIP, "the healthy endpoint answered");

        // The rejecting endpoint is cooled down for the *terminal* interval, not the transient one.
        let until = client.health[0].load(Ordering::Relaxed);
        let remaining = until.saturating_sub(super::now_millis());
        assert!(
            remaining > super::ENDPOINT_COOLDOWN_MS,
            "a 401 endpoint must earn more than the {}ms transient cooldown, got {remaining}ms",
            super::ENDPOINT_COOLDOWN_MS
        );
        assert!(
            remaining <= super::TERMINAL_COOLDOWN_MS,
            "and no more than the terminal one"
        );

        bad_h.abort();
        good_h.abort();
    }

    /// #2525: a refusing endpoint asked again and again, by calls in flight together and as the last
    /// resort while it cools, begins one cool-down and says so once.
    #[tokio::test]
    async fn a_refusing_endpoint_is_cooled_and_logged_once_per_cool_down() {
        let (bad, bad_h) = unauthorized_rpc().await;
        let client = RpcClient::new(vec![bad]).unwrap();
        for _ in 0..3 {
            client.block_number().await.unwrap_err();
        }
        futures::future::join_all((0..8).map(|_| client.block_number())).await;
        assert_eq!(client.terminal_cooldowns[0].load(Ordering::Relaxed), 1);
        let remaining = client.health[0]
            .load(Ordering::Relaxed)
            .saturating_sub(super::now_millis());
        assert!(
            remaining > super::ENDPOINT_COOLDOWN_MS,
            "still cooling: {remaining}ms"
        );

        // An answer ends the cool-down, so the next refusal begins and logs another.
        client.mark_healthy(0);
        client.block_number().await.unwrap_err();
        assert_eq!(client.terminal_cooldowns[0].load(Ordering::Relaxed), 2);
        bad_h.abort();
    }

    /// The other half of the contract: a merely-broken endpoint keeps the short cooldown, so a blip
    /// does not get punished like a credential failure.
    #[tokio::test]
    async fn a_transiently_broken_endpoint_keeps_the_short_cooldown() {
        let (broken, broken_h, _hits) = broken_rpc().await;
        let (good, good_h) = fake_rpc(1).await;
        let client = RpcClient::new(vec![broken, good]).unwrap();

        client
            .block_number()
            .await
            .expect("recovers via the healthy endpoint");

        let until = client.health[0].load(Ordering::Relaxed);
        let remaining = until.saturating_sub(super::now_millis());
        assert!(
            remaining <= super::ENDPOINT_COOLDOWN_MS,
            "a 500 is transient and must keep the short cooldown, got {remaining}ms"
        );

        broken_h.abort();
        good_h.abort();
    }

    #[tokio::test]
    async fn a_tip_get_logs_goes_to_an_endpoint_that_holds_its_to_block() {
        use axum::{extract::State, routing::post, Json, Router};
        use serde_json::{json, Value};

        // Arc's public endpoints, measured 2026-09-24: a `toBlock` past their own head is refused
        // with -32014 while Alchemy, a block ahead, answered the tip.
        async fn endpoint(head: u64) -> (String, Arc<AtomicU64>, tokio::task::JoinHandle<()>) {
            async fn handler(
                State((head, refused)): State<(u64, Arc<AtomicU64>)>,
                Json(req): Json<Value>,
            ) -> Json<Value> {
                let body = match req["method"].as_str().unwrap_or("") {
                    "eth_blockNumber" => json!({"result": format!("0x{head:x}")}),
                    "eth_getLogs" => {
                        let to = req["params"][0]["toBlock"].as_str().unwrap();
                        if u64::from_str_radix(&to[2..], 16).unwrap() > head {
                            refused.fetch_add(1, Ordering::Relaxed);
                            json!({"error": {"code": -32014, "message": "requested data not available"}})
                        } else {
                            json!({"result": []})
                        }
                    }
                    _ => json!({"result": null}),
                };
                let mut body = body;
                body["jsonrpc"] = json!("2.0");
                body["id"] = json!(1);
                Json(body)
            }
            let refused = Arc::new(AtomicU64::new(0));
            let app = Router::new()
                .route("/", post(handler))
                .with_state((head, refused.clone()));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let h = tokio::spawn(async move {
                let _ = axum::serve(listener, app).await;
            });
            (format!("http://{addr}/"), refused, h)
        }

        let (ahead, ahead_refused, h1) = endpoint(1_000).await;
        let (behind, behind_refused, h2) = endpoint(999).await;
        // Two calls per poll over two endpoints: plain round-robin sends every getLogs to `behind`.
        let c = RpcClient::new(vec![ahead, behind]).unwrap();

        for _ in 0..6 {
            let before = c.request_count();
            let tip = c.block_number().await.unwrap();
            c.get_logs(&[], &["0xaa".into()], tip - 10, tip)
                .await
                .unwrap();
            assert_eq!(
                c.request_count() - before,
                2,
                "one tip call and one getLogs per poll"
            );
        }
        assert_eq!(ahead_refused.load(Ordering::Relaxed), 0);
        assert_eq!(
            behind_refused.load(Ordering::Relaxed),
            0,
            "a getLogs was sent to an endpoint not known to hold its toBlock"
        );
        h1.abort();
        h2.abort();
    }

    /// Issue #150: the failover path itself, not just the ordering maths. The first endpoint is broken,
    /// so the call must still succeed via the second, and the dead one must be marked unhealthy so
    /// subsequent calls stop paying its timeout. Previously only `endpoint_order`'s sorting was tested -
    /// which would happily pass even if `call` never retried at all.
    #[tokio::test]
    async fn a_failed_call_recovers_via_the_next_endpoint_and_cools_the_dead_one() {
        let (broken, hb, broken_hits) = broken_rpc().await;
        let (good, hg) = fake_rpc(1).await;
        let c = RpcClient::new(vec![broken, good]).unwrap();

        // The cursor starts at 0, so the broken endpoint is tried FIRST - the case under test.
        let got = c
            .block_number()
            .await
            .expect("the call must survive one dead endpoint");
        assert_eq!(
            got, HEALTHY_TIP,
            "the answer must come from the healthy endpoint"
        );
        assert!(
            broken_hits.load(Ordering::Relaxed) >= 1,
            "the broken endpoint should actually have been tried"
        );
        assert_eq!(c.request_count(), 2, "one failed attempt, then one success");

        // The dead endpoint is in cooldown, so it now sorts last…
        assert_eq!(
            *c.endpoint_order().last().unwrap(),
            0,
            "the failed endpoint must sink to the back"
        );
        // …and the healthy one is not penalised.
        assert_eq!(c.health[1].load(Ordering::Relaxed), 0);

        // A second call still succeeds, and skips straight to the good endpoint.
        let before = c.request_count();
        assert_eq!(c.block_number().await.unwrap(), HEALTHY_TIP);
        assert_eq!(
            c.request_count() - before,
            1,
            "a cooled-down endpoint must not be retried on every call"
        );

        hb.abort();
        hg.abort();
    }

    /// With every endpoint broken there is nothing to fail over TO, so the call must surface an error
    /// rather than hang or quietly return a default - the tip loop's stall detection depends on it.
    #[tokio::test]
    async fn a_call_fails_when_no_endpoint_can_answer() {
        let (b1, h1, _) = broken_rpc().await;
        let (b2, h2, _) = broken_rpc().await;
        let c = RpcClient::new(vec![b1, b2]).unwrap();
        assert!(c.block_number().await.is_err());
        assert_eq!(
            c.request_count(),
            2,
            "every endpoint tried before giving up"
        );
        h1.abort();
        h2.abort();
    }

    /// Issue #150: every endpoint is checked individually. `call`-based verification would be useless
    /// here - it fails over past the bad endpoint and reports success, which is exactly how a
    /// mixed-chain pool hides.
    #[tokio::test]
    async fn a_wrong_chain_endpoint_is_rejected_even_when_its_neighbours_are_right() {
        let (good1, h1) = fake_rpc(42161).await;
        let (good2, h2) = fake_rpc(42161).await;
        let (wrong, h3) = fake_rpc(8453).await;

        // All correct → starts.
        let ok = RpcClient::new(vec![good1.clone(), good2.clone()]).unwrap();
        assert!(ok.verify_chain_ids(42161).await.is_ok());

        // One wrong endpoint among healthy ones → refuse, naming the chain it is actually on.
        let mixed = RpcClient::new(vec![good1, good2.clone(), wrong.clone()]).unwrap();
        let err = mixed.verify_chain_ids(42161).await.unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("8453"), "should name the wrong chain: {msg}");
        assert!(msg.contains("42161"), "and the expected one: {msg}");

        // Order must not matter - the bad endpoint first is just as fatal.
        let mixed2 = RpcClient::new(vec![wrong, good2]).unwrap();
        assert!(mixed2.verify_chain_ids(42161).await.is_err());

        for h in [h1, h2, h3] {
            h.abort();
        }
    }

    /// Startup must not be held hostage by a dead endpoint. `verify_chain_ids` runs before the first
    /// block is fetched, so its cost lands on time-to-first-index; done sequentially at the client's
    /// 20 s timeout, a default pool with several unreachable endpoints delayed indexing by over a
    /// minute (measured - it is what made the CI footprint job start failing).
    ///
    /// Four black-holed endpoints alongside one good one must still complete in a few seconds.
    #[tokio::test]
    async fn verification_is_bounded_even_when_most_endpoints_hang() {
        let (good, h) = fake_rpc(1).await;
        // 203.0.113.0/24 is TEST-NET-3 (RFC 5737): reserved for documentation, routed nowhere, so
        // connections hang rather than being refused - the case a per-endpoint timeout exists for.
        let mut urls: Vec<String> = (1..=4)
            .map(|i| format!("http://203.0.113.{i}:8545/"))
            .collect();
        urls.push(good);
        let c = RpcClient::new(urls).unwrap();

        let started = std::time::Instant::now();
        let r =
            tokio::time::timeout(std::time::Duration::from_secs(20), c.verify_chain_ids(1)).await;
        let elapsed = started.elapsed();

        assert!(
            r.is_ok(),
            "verification must not hang past its own deadline"
        );
        assert!(
            r.unwrap().is_ok(),
            "unreachable endpoints must not fail startup"
        );
        assert!(
            elapsed < std::time::Duration::from_secs(12),
            "four hanging endpoints took {elapsed:?} - the checks are not concurrent/bounded, and \
             that time is paid before a single block is indexed"
        );
        h.abort();
    }

    /// The URL, the listener that must stay alive, and the sockets filling its accept queue.
    type Saturated = (String, tokio::net::TcpListener, Vec<tokio::net::TcpStream>);

    /// A loopback address whose TCP connect hangs: a listener nobody accepts, with its accept queue
    /// deliberately filled. Unlike a TEST-NET address, which some networks route to a middlebox
    /// that completes the handshake, this needs no network and no root. `None` when the queue could
    /// not be filled (a low fd limit), so the caller can say it measured nothing.
    async fn saturated_listener() -> Option<Saturated> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut held = Vec::new();
        for _ in 0..2048 {
            match tokio::time::timeout(
                std::time::Duration::from_millis(50),
                tokio::net::TcpStream::connect(addr),
            )
            .await
            {
                Ok(Ok(s)) => held.push(s),
                Ok(Err(_)) => return None,
                Err(_) => return Some((format!("http://{addr}/"), listener, held)),
            }
        }
        None
    }

    /// #3356: a request against a blackholed endpoint must fail over inside the connect timeout,
    /// not wait out the whole request deadline. Before the connect timeout this took the client's
    /// full 20 s.
    #[tokio::test]
    async fn an_unroutable_endpoint_fails_over_within_the_connect_timeout() {
        let Some((dead, _listener, _held)) = saturated_listener().await else {
            // The environment could not fill an accept queue, so there is nothing to measure.
            return;
        };
        let (good, h) = fake_rpc(1).await;
        let c = RpcClient::new(vec![dead, good]).unwrap();

        let started = std::time::Instant::now();
        let tip = tokio::time::timeout(std::time::Duration::from_secs(10), c.block_number())
            .await
            .expect("failover hung past the request deadline")
            .expect("the healthy endpoint must answer");
        let elapsed = started.elapsed();

        assert_eq!(tip, HEALTHY_TIP);
        assert!(
            elapsed < std::time::Duration::from_secs(6),
            "a blackholed endpoint held the call for {elapsed:?} - the connect timeout is not \
             bounding it"
        );
        h.abort();
    }

    /// Accepts connections and never answers, the shape of mainnet.gateway.tenderly.co on 2026-10-05.
    async fn silent_rpc() -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((sock, _)) = listener.accept().await {
                held.push(sock);
            }
        });
        (format!("http://{addr}/"), handle)
    }

    /// #1885: an endpoint that never answered `eth_chainId` cost startup the verify deadline, then the
    /// client's whole 20 s timeout on the first real call, because it was left healthy.
    #[tokio::test]
    async fn a_silent_endpoint_costs_startup_at_most_its_short_budget() {
        let (silent, hs) = silent_rpc().await;
        let (good, hg) = fake_rpc(1).await;
        let c = RpcClient::new(vec![silent, good]).unwrap();

        let started = std::time::Instant::now();
        let r = tokio::time::timeout(std::time::Duration::from_secs(30), async {
            c.verify_chain_ids(1).await?;
            c.block_number().await
        })
        .await;
        let elapsed = started.elapsed();

        assert_eq!(r.expect("startup hung").unwrap(), HEALTHY_TIP);
        assert!(
            elapsed < std::time::Duration::from_secs(3),
            "a silent endpoint held startup for {elapsed:?}"
        );
        assert!(
            c.endpoint_order().contains(&0),
            "a silent endpoint is unverified, not dropped"
        );
        hs.abort();
        hg.abort();
    }

    /// The shorter budget must not wave through a wrong-chain endpoint that answers in time.
    #[tokio::test]
    async fn a_wrong_chain_endpoint_beside_a_silent_one_is_still_rejected() {
        let (silent, hs) = silent_rpc().await;
        let (wrong, hw) = fake_rpc(8453).await;
        let c = RpcClient::new(vec![silent, wrong]).unwrap();
        let err = c.verify_chain_ids(1).await.unwrap_err();
        assert!(format!("{err:#}").contains("8453"), "{err:#}");
        hs.abort();
        hw.abort();
    }

    /// Offline is not the same as wrong. Nuthatch tolerates an endpoint being down at startup (the
    /// health/cooldown machinery handles it), so an unreachable URL must warn, not block the boot.
    #[tokio::test]
    async fn an_unreachable_endpoint_does_not_block_startup() {
        let (good, h) = fake_rpc(1).await;
        // Port 1 on loopback: nothing listens, connection refused immediately.
        let c = RpcClient::new(vec![good, "http://127.0.0.1:1/".to_string()]).unwrap();
        assert!(
            c.verify_chain_ids(1).await.is_ok(),
            "an endpoint that is merely down must not prevent indexing"
        );
        h.abort();
    }

    /// The error text reaches operator logs, and provider URLs routinely carry the API key in the
    /// path. It must name the host and nothing more.
    #[tokio::test]
    async fn the_mismatch_error_redacts_the_api_key() {
        let (wrong, h) = fake_rpc(8453).await;
        let with_key = format!(
            "{}v3/SUPERSECRETKEY",
            wrong.trim_end_matches('/').to_string() + "/"
        );
        let c = RpcClient::new(vec![with_key]).unwrap();
        let msg = format!("{:#}", c.verify_chain_ids(1).await.unwrap_err());
        assert!(!msg.contains("SUPERSECRETKEY"), "leaked the API key: {msg}");
        h.abort();
    }

    /// An endpoint that errors on its first `eth_chainId` and then answers as chain `chain_id`, with
    /// a tip of `tip`: one that was down for the startup check and came back.
    async fn late_rpc(chain_id: u64, tip: u64) -> (String, tokio::task::JoinHandle<()>) {
        use axum::{extract::State, routing::post, Json, Router};
        use serde_json::{json, Value};
        let first = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let app = Router::new()
            .route(
                "/",
                post(
                    move |State(first): State<Arc<std::sync::atomic::AtomicBool>>,
                          Json(req): Json<Value>| async move {
                        let method = req["method"].as_str().unwrap_or_default().to_string();
                        if method == "eth_chainId" && first.swap(false, Ordering::SeqCst) {
                            return Json(
                                json!({"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"warming up"}}),
                            );
                        }
                        let result = match method.as_str() {
                            "eth_chainId" => json!(format!("0x{chain_id:x}")),
                            _ => json!(format!("0x{tip:x}")),
                        };
                        Json(json!({"jsonrpc":"2.0","id":1,"result":result}))
                    },
                ),
            )
            .with_state(first);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}/"), handle)
    }

    /// #2161: an endpoint whose chain could not be checked at startup was used for data unverified.
    /// It is asked its chain before it serves anything, and the wrong one serves nothing.
    #[tokio::test]
    async fn an_endpoint_unverified_at_startup_is_checked_before_it_serves() {
        let (wrong, hw) = late_rpc(8453, 0x9999).await;
        let c = RpcClient::new(vec![wrong]).unwrap();
        c.verify_chain_ids(1).await.unwrap();
        let err = c
            .block_number()
            .await
            .expect_err("a chain-8453 endpoint answered for chain 1");
        assert!(format!("{err:#}").contains("8453"), "{err:#}");
        assert_eq!(super::class_of(&err), Some(super::FailureClass::Terminal));

        let (right, hr) = late_rpc(1, 0x9999).await;
        let c = RpcClient::new(vec![right]).unwrap();
        c.verify_chain_ids(1).await.unwrap();
        assert_eq!(
            c.block_number().await.unwrap(),
            0x9999,
            "the right chain, late, is admitted"
        );
        hw.abort();
        hr.abort();
    }

    /// #2113: an unreachable fallback failed every question asked of each endpoint, so the
    /// address-history cursor never advanced. It is cooled and left out, as every other call does.
    #[tokio::test]
    async fn one_unreachable_endpoint_does_not_fail_a_question_asked_of_each() {
        let (good, h) = fake_rpc(1).await;
        let c = RpcClient::with_fallbacks(vec![good], vec!["http://127.0.0.1:1/".into()]).unwrap();
        let answers = c
            .call_each("eth_chainId", serde_json::json!([]))
            .await
            .expect("the healthy primary answered");
        assert_eq!(answers, vec![serde_json::json!("0x1")]);
        let mut seen = Vec::new();
        c.visit_each("eth_chainId", serde_json::json!([]), &mut |a| {
            seen.push(a.is_ok())
        })
        .await;
        assert_eq!(seen, vec![true], "only the answer is handed on");

        // Two primaries asked in turn, so the dead one is asked first or after the answer, and
        // fails the call in neither order.
        for &dead_first in &[true, false] {
            let (good, h) = fake_rpc(1).await;
            let dead = "http://127.0.0.1:1/".to_string();
            let urls = if dead_first {
                vec![dead, good]
            } else {
                vec![good, dead]
            };
            let c = RpcClient::new(urls).unwrap();
            let answers = c
                .call_each("eth_chainId", serde_json::json!([]))
                .await
                .expect("one endpoint answered");
            assert_eq!(answers, vec![serde_json::json!("0x1")], "{dead_first}");
            h.abort();
        }

        let dead = RpcClient::new(vec!["http://127.0.0.1:1/".into()]).unwrap();
        assert!(dead
            .call_each("eth_chainId", serde_json::json!([]))
            .await
            .is_err());
        h.abort();
    }

    /// #2113's comment: `call_each` spoke to every endpoint directly, so one unverified at startup
    /// answered for another chain without the admission #2161 gives the pool.
    #[tokio::test]
    async fn a_question_asked_of_each_admits_an_unverified_endpoint_first() {
        let (right, hr) = fake_rpc(1).await;
        let (wrong, hw) = late_rpc(8453, 0x9999).await;
        let c = RpcClient::new(vec![right, wrong]).unwrap();
        c.verify_chain_ids(1).await.unwrap();
        let answers = c
            .call_each("eth_blockNumber", serde_json::json!([]))
            .await
            .unwrap();
        assert_eq!(
            answers,
            vec![serde_json::json!(HEALTHY_TIP_HEX)],
            "the chain-8453 endpoint answered"
        );
        hr.abort();
        hw.abort();
    }

    /// #2225: `"error": null` beside a result is a success that spells the field out.
    #[tokio::test]
    async fn a_null_error_beside_a_result_is_a_success() {
        let (url, h) =
            canned_rpc(serde_json::json!({"jsonrpc":"2.0","id":1,"result":"0x10","error":null}))
                .await;
        let c = RpcClient::new(vec![url]).unwrap();
        assert_eq!(c.block_number().await.unwrap(), 0x10);
        h.abort();
        assert_eq!(
            super::decode_call_batch(
                &serde_json::json!([{"id":0,"result":"0xab","error":null}]),
                1
            )
            .unwrap(),
            vec![Some("0xab".to_string())]
        );
    }

    /// #2226: a revert in a shape not on the explicit list is the node's answer at a pinned block.
    /// It must be refused by name, never classed transient and asked again for ever.
    #[test]
    fn an_unlisted_revert_shape_is_not_transient() {
        for item in [
            serde_json::json!({"code":-32603,"message":"execution reverted"}),
            serde_json::json!({"code":-32000,"message":"Reverted 0x08c379a0"}),
        ] {
            let err = super::decode_call_batch(&serde_json::json!([{"id":0,"error":item}]), 1)
                .unwrap_err();
            assert_eq!(
                super::class_of(&err),
                Some(super::FailureClass::Terminal),
                "{err:#}"
            );
            assert!(format!("{err:#}").contains("does not recognise"), "{err:#}");
        }
    }

    /// #2222: a log a reorg took back is not stored, whichever call a provider marks it on.
    #[tokio::test]
    async fn a_removed_log_is_not_returned() {
        let log = |li: u64, removed: bool| {
            serde_json::json!({"address":"0xaa","topics":["0x01"],"data":"0x",
                "blockNumber":"0xa","blockHash":"0xbh","transactionHash":"0xtx",
                "logIndex":format!("0x{li:x}"),"removed":removed})
        };
        let (url, h) = canned_rpc(serde_json::json!({"jsonrpc":"2.0","id":1,
            "result":[log(0, false), log(1, true), log(2, false)]}))
        .await;
        let c = RpcClient::new(vec![url]).unwrap();
        let got = c.get_logs(&[], &["0x01".into()], 10, 10).await.unwrap();
        h.abort();
        assert_eq!(
            got.iter().map(|l| l.log_index).collect::<Vec<_>>(),
            vec![0, 2]
        );
    }

    fn stray_log(block: u64, li: u64, address: &str, topic0: &str) -> serde_json::Value {
        serde_json::json!({"address":address,"topics":[topic0],"data":"0x",
            "blockNumber":format!("0x{block:x}"),"blockHash":"0xbh","transactionHash":"0xtx",
            "logIndex":format!("0x{li:x}")})
    }

    /// #2695: a log the filter does not match is dropped; the next window would otherwise store
    /// and fold it a second time. (A log outside the block range is an error, tested below.)
    #[tokio::test]
    async fn a_log_the_filter_does_not_match_is_not_returned() {
        let (url, h) = canned_rpc(serde_json::json!({"jsonrpc":"2.0","id":1, "result":[
            stray_log(10, 1, "0xAA", "0x01"),
            stray_log(10, 2, "0xbb", "0x01"),
            stray_log(10, 3, "0xaa", "0x02"),
        ]}))
        .await;
        let c = RpcClient::new(vec![url]).unwrap();
        let got = c
            .get_logs(&["0xaa".into()], &["0x01".into()], 10, 10)
            .await
            .unwrap();
        h.abort();
        assert_eq!(got.iter().map(|l| l.log_index).collect::<Vec<_>>(), vec![1]);
    }

    /// A provider that answered `[m, m]` with block m-1's logs and no error (seen on Polygon).
    /// Taking it as "block m is empty" moves the cursor past logs nobody validated, so the answer
    /// is refused as an error the caller retries.
    #[tokio::test]
    async fn the_tip_block_answered_with_the_previous_blocks_logs_is_an_error() {
        let (url, h) = canned_rpc(serde_json::json!({"jsonrpc":"2.0","id":1,
            "result":[stray_log(99, 0, "0xaa", "0x01")]}))
        .await;
        let c = RpcClient::new(vec![url]).unwrap();
        let err = c
            .get_logs(&["0xaa".into()], &["0x01".into()], 100, 100)
            .await
            .unwrap_err();
        h.abort();
        assert_eq!(super::class_of(&err), Some(super::FailureClass::Transient));
        assert!(format!("{err:#}").contains("outside the range"), "{err:#}");
    }

    /// The backfill shape: a wide range where one log lies past the end, or before the start.
    #[tokio::test]
    async fn a_backfill_range_with_one_log_outside_it_is_an_error() {
        for stray in [99, 111] {
            let (url, h) = canned_rpc(serde_json::json!({"jsonrpc":"2.0","id":1, "result":[
                stray_log(100, 0, "0xaa", "0x01"),
                stray_log(105, 1, "0xaa", "0x01"),
                stray_log(stray, 2, "0xaa", "0x01"),
            ]}))
            .await;
            let c = RpcClient::new(vec![url]).unwrap();
            let r = c
                .get_logs(&["0xaa".into()], &["0x01".into()], 100, 110)
                .await;
            h.abort();
            assert!(
                r.is_err(),
                "a log from block {stray} must refuse the answer"
            );
        }
    }

    /// The bad answer cools its endpoint down; the next call is served by the healthy one.
    #[tokio::test]
    async fn a_pool_retries_a_range_lie_on_the_next_provider() {
        let (liar, h1) = canned_rpc(serde_json::json!({"jsonrpc":"2.0","id":1,
            "result":[stray_log(99, 0, "0xaa", "0x01")]}))
        .await;
        let (honest, h2) = canned_rpc(serde_json::json!({"jsonrpc":"2.0","id":1,
            "result":[stray_log(100, 0, "0xaa", "0x01")]}))
        .await;
        let c = RpcClient::new(vec![liar, honest]).unwrap();
        let mut got = None;
        for _ in 0..3 {
            if let Ok(l) = c
                .get_logs(&["0xaa".into()], &["0x01".into()], 100, 100)
                .await
            {
                got = Some(l);
                break;
            }
        }
        h1.abort();
        h2.abort();
        let got = got.expect("the honest provider answers within a few tries");
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].block_number, 100);
    }

    /// #2155: one endpoint refusing our key is not the pool refusing it. The verdict of a call that
    /// another endpoint failed for a passing reason must not read as terminal, or a retry site that
    /// stops on terminal gives up on a pool that will recover (#538).
    #[tokio::test]
    async fn one_endpoint_refusing_credentials_is_not_the_pools_verdict() {
        let (down, hd, _) = broken_rpc().await;
        let (refusing, hu) = unauthorized_rpc().await;
        let c = RpcClient::new(vec![down, refusing]).unwrap();
        for _ in 0..2 {
            let err = c.block_number().await.unwrap_err();
            assert_ne!(
                super::class_of(&err),
                Some(super::FailureClass::Terminal),
                "{err:#}"
            );
        }
        let (refusing, hu2) = unauthorized_rpc().await;
        let only = RpcClient::new(vec![refusing]).unwrap();
        let err = only.block_number().await.unwrap_err();
        assert_eq!(super::class_of(&err), Some(super::FailureClass::Terminal));
        hd.abort();
        hu.abort();
        hu2.abort();
    }

    use super::{redact_url, select_rpcs, RpcClient};

    fn v<const N: usize>(xs: [&str; N]) -> Vec<String> {
        xs.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn a_failed_endpoint_is_tried_last_until_it_cools_down() {
        let c = RpcClient::new(v(["http://a", "http://b", "http://c"])).unwrap();
        // Endpoint 1 (b) just failed → it must sink to the back of the try order.
        c.mark_unhealthy(1);
        for _ in 0..5 {
            let order = c.endpoint_order();
            assert_eq!(order.len(), 3);
            assert_eq!(
                *order.last().unwrap(),
                1,
                "unhealthy endpoint is tried last"
            );
            // The two healthy endpoints lead, in some round-robin order.
            assert!(order[..2].contains(&0) && order[..2].contains(&2));
        }
        // A success clears it - back into normal rotation, no longer forced last.
        c.mark_healthy(1);
        let mut seen_first = false;
        for _ in 0..3 {
            if c.endpoint_order()[0] == 1 {
                seen_first = true;
            }
        }
        assert!(seen_first, "a recovered endpoint rejoins the round-robin");
    }

    #[test]
    fn a_fallback_carries_no_load_while_a_primary_is_healthy() {
        let c =
            RpcClient::with_fallbacks(v(["http://a", "http://b"]), v(["http://paid", "http://a"]))
                .unwrap();
        assert_eq!(
            c.urls.len(),
            3,
            "a fallback already in the pool is not added twice"
        );
        for _ in 0..4 {
            let order = c.endpoint_order();
            assert!(order[..2].contains(&0) && order[..2].contains(&1));
            assert_eq!(order[2], 2);
        }
        c.mark_unhealthy(0);
        assert_eq!(c.endpoint_order(), vec![1, 2, 0]);
        c.mark_unhealthy(1);
        assert_eq!(
            c.endpoint_order()[0],
            2,
            "every primary cooling: the fallback answers"
        );
    }

    #[test]
    fn a_fallback_ahead_of_the_primaries_still_waits_behind_them() {
        let c = RpcClient::with_fallbacks(v(["http://a", "http://b"]), v(["http://paid"])).unwrap();
        c.heads[0].store(99, Ordering::Relaxed);
        c.heads[1].store(100, Ordering::Relaxed);
        c.heads[2].store(100, Ordering::Relaxed);
        for _ in 0..4 {
            assert_eq!(c.endpoint_order_holding(Some(100)), vec![1, 0, 2]);
        }
    }

    #[test]
    fn no_override_keeps_the_configured_pool() {
        assert_eq!(select_rpcs(&[], v(["a", "b"])), v(["a", "b"]));
    }

    #[test]
    fn explicit_override_excludes_configured_fallbacks() {
        assert_eq!(select_rpcs(&v(["mine"]), v(["a", "b"])), v(["mine"]));
    }

    #[test]
    fn selected_pool_deduplicates_its_own_urls() {
        assert_eq!(select_rpcs(&v(["m", "m", "n"]), v(["a"])), v(["m", "n"]));
    }

    #[test]
    fn redact_url_keeps_only_scheme_and_host() {
        // The API key in the path or query must never survive into a log line.
        assert_eq!(
            redact_url("https://mainnet.infura.io/v3/SECRETKEY"),
            "https://mainnet.infura.io"
        );
        assert_eq!(
            redact_url("https://eth.g.alchemy.com/v2/KEY?token=x"),
            "https://eth.g.alchemy.com"
        );
        assert_eq!(redact_url("http://localhost:8545"), "http://localhost:8545");
        assert_eq!(redact_url("https://host:8545/"), "https://host:8545");
        // Userinfo sits before the host, so a prefix kept it (#1589).
        assert_eq!(
            redact_url("https://alice:SECRET@rpc.example.com/path"),
            "https://rpc.example.com"
        );
        assert_eq!(
            redact_url("https://tok@rpc.example.com:8545"),
            "https://rpc.example.com:8545"
        );
        assert!(!redact_url("not a url with SECRET").contains("SECRET"));
        assert!(!redact_url("rpc.example.com/v2/SECRET").contains("SECRET"));
        // An embedding host's endpoint name is all it has to say which endpoint refused (#2933).
        assert_eq!(redact_url("main"), "main");
        assert_eq!(
            redact_url("ethereum-rpc.publicnode.com"),
            "ethereum-rpc.publicnode.com"
        );
    }

    /// **RFC-0029 §6g.** A body-read *timeout* must narrow; a body *syntax* error must not.
    ///
    /// This is the distinction the fix turns on, and getting it backwards is worse in both directions:
    /// classifying every decode failure as narrowable would split a garbage-returning endpoint down to
    /// single blocks, and classifying every one as transient is what aborted an OBIB case-1 backfill
    /// five times at the same width.
    ///
    /// Driven through a real server rather than a hand-built `reqwest::Error`, because the whole bug
    /// was that we mis-read what reqwest reports for a slow body - a fake error would encode the same
    /// assumption that was wrong.
    #[tokio::test]
    async fn a_slow_body_narrows_but_a_malformed_one_does_not() {
        use super::{class_of, FailureClass, RpcClient};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        // A server that sends headers and a Content-Length it never satisfies, so the client blocks
        // reading the body until its own timeout fires - exactly the shape a large-but-slow response
        // has, without needing to move megabytes.
        async fn serve(stall: bool) -> String {
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = l.local_addr().unwrap();
            tokio::spawn(async move {
                if let Ok((mut sock, _)) = l.accept().await {
                    // Answer only after the request is in, as a real server does: a reply that lands
                    // while the client is still sending reads as a send error, not a slow body.
                    let mut buf = vec![0u8; 1 << 16];
                    let _ = sock.read(&mut buf).await;
                    let body = if stall {
                        // Promise 4 MB, send 3 bytes, then hold the connection open.
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 4194304\r\n\r\n{\"j"
                    } else {
                        // Complete, well-formed HTTP carrying JSON that is not JSON.
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 9\r\n\r\nnot-json!"
                    };
                    let _ = sock.write_all(body.as_bytes()).await;
                    let _ = sock.flush().await;
                    if stall {
                        tokio::time::sleep(std::time::Duration::from_secs(120)).await;
                    }
                }
            });
            format!("http://{addr}")
        }

        let stalled = |from, to| async move {
            let url = serve(true).await;
            let c = RpcClient::with_timeout(vec![url], std::time::Duration::from_secs(1)).unwrap();
            c.get_logs(&[], &[], from, to)
                .await
                .expect_err("a stalled body must fail")
        };

        // The stalling case: the client gives up mid-body. Over a range, that is a size signal.
        let err = stalled(1, 2).await;
        assert!(
            matches!(class_of(&err), Some(FailureClass::Narrowable { .. })),
            "a body-read timeout must be narrowable so the *unbounded* classified split handles it, \
             not the one-shot speculative one: {err:#}"
        );
        assert!(
            crate::chunker::is_result_too_large(&err),
            "…and the chunker must agree, since that is what actually triggers the split"
        );

        // #2693: one block has nothing to halve, so its stall is retried, not called over the cap.
        let err = stalled(1, 1).await;
        assert!(
            matches!(class_of(&err), Some(FailureClass::Transient)),
            "{err:#}"
        );
        assert!(!crate::chunker::is_result_too_large(&err), "{err:#}");

        // The malformed case: halving buys nothing, so it stays transient.
        let url = serve(false).await;
        let c = RpcClient::new(vec![url]).unwrap();
        let err = c
            .post_one_for_test(
                &serde_json::json!({"jsonrpc":"2.0","id":1,"method":"eth_blockNumber"}),
            )
            .await
            .expect_err("non-JSON must fail");
        assert!(
            matches!(class_of(&err), Some(FailureClass::Transient)),
            "garbage is not smaller in halves - splitting a dead endpoint to single blocks is the \
             failure RFC-0028 was avoiding: {err:#}"
        );
        assert!(!crate::chunker::is_result_too_large(&err));
    }

    /// #2702: a header batch answering one id twice is refused, not settled by whichever came last.
    #[tokio::test]
    async fn a_header_batch_with_a_duplicate_id_is_refused() {
        let header =
            |ts: u64| serde_json::json!({"number": "0x64", "timestamp": format!("0x{ts:x}")});
        let (url, server) = canned_rpc(serde_json::json!([
            {"jsonrpc": "2.0", "id": 0, "result": header(100)},
            {"jsonrpc": "2.0", "id": 0, "result": header(200)},
        ]))
        .await;
        let c = super::RpcClient::new(vec![url]).unwrap();
        let got = c.block_timestamps(&[100]).await;
        server.abort();
        let err = got.expect_err("two answers for one block");
        assert!(format!("{err:#}").contains("duplicate id"), "{err:#}");
    }

    /// **RFC-0029 §6h.** A timestamp batch too large to read must be *halved*, not reissued at the
    /// same size until the attempts run out.
    ///
    /// This is the third appearance of one defect - `getLogs` status codes (slice 1), `getLogs` body
    /// reads (#230), and now the timestamp batch - so the test asserts the *general* property: a
    /// batched RPC call narrows on a size failure. A server that refuses anything above a threshold
    /// stands in for "the body took longer than the timeout to read", which is what actually happens
    /// on a real endpoint and is impractical to reproduce deterministically.
    #[tokio::test]
    async fn a_timestamp_batch_halves_instead_of_retrying_the_same_size() {
        use axum::{routing::post, Json, Router};
        use serde_json::{json, Value};
        use std::sync::atomic::{AtomicUsize, Ordering};

        // Refuses batches larger than 50 with a cap error; serves anything smaller.
        static SEEN_MAX: AtomicUsize = AtomicUsize::new(0);
        static CALLS: AtomicUsize = AtomicUsize::new(0);
        SEEN_MAX.store(0, Ordering::SeqCst);
        CALLS.store(0, Ordering::SeqCst);

        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let app = Router::new().route(
            "/",
            post(|Json(req): Json<Vec<Value>>| async move {
                    let n_items = req.len();
                    CALLS.fetch_add(1, Ordering::SeqCst);
                    SEEN_MAX.fetch_max(n_items, Ordering::SeqCst);
                    if n_items > 50 {
                        // The shape a provider uses for "your response would be too big".
                        Json(json!({"jsonrpc":"2.0","id":0,"error":{"code":-32602,"message":"Log response size exceeded"}}))
                    } else {
                        // `id` is the index within the batch, which is what the client maps back.
                        let items: Vec<Value> = req.iter()
                            .map(|item| json!({"jsonrpc":"2.0","id":item["id"],"result":{"timestamp":"0x1"}}))
                            .collect();
                        Json(Value::Array(items))
                    }
            }),
        );
        let server = tokio::spawn(async move {
            axum::serve(l, app).await.unwrap();
        });

        let c = RpcClient::new(vec![format!("http://{addr}")]).unwrap();
        let blocks: Vec<u64> = (1..=200).collect();
        let got = c
            .block_timestamps(&blocks)
            .await
            .expect("a batch that is merely too large must be split, not fatal");

        assert_eq!(got.len(), 200, "every block must come back after splitting");
        server.abort();
        assert!(
            CALLS.load(Ordering::SeqCst) > 1,
            "it must have split at all - one call means it never narrowed"
        );
        // 200 -> 100 -> 50: the first size the server accepts. If it had merely retried, the max would
        // have stayed at 200 and the call would have failed.
        assert!(
            SEEN_MAX.load(Ordering::SeqCst) <= 200,
            "sanity: the server saw the batch it was sent"
        );
    }

    /// **Issue #241 item 7.** A provider that caps **batch count** must still converge.
    ///
    /// `arbitrum.drpc.org` refuses with "Batch of more than 3 requests are not allowed on free plan",
    /// which matches no cap marker and so classified `Transient` - the narrowing existed and was never
    /// reached. The reported symptom was a window walking `781 → 234 → 220 → 218 → 218 …` and
    /// stalling, because shrinking a *block range* cannot satisfy a limit that counts *requests*.
    ///
    /// The server here mimics that exactly: it rejects on count, with a message containing no
    /// size language whatsoever.
    #[tokio::test]
    async fn a_batch_count_limit_converges_rather_than_stalling() {
        use super::RpcClient;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        static SMALLEST: AtomicUsize = AtomicUsize::new(usize::MAX);
        SMALLEST.store(usize::MAX, Ordering::SeqCst);

        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = l.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 1 << 20];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]).to_string();
                    let items = req.matches("eth_getBlockByNumber").count();
                    if items > 0 {
                        SMALLEST.fetch_min(items, Ordering::SeqCst);
                    }
                    // Free-plan batch cap: **counts requests**, says nothing about size.
                    let body = if items > 3 {
                        r#"{"jsonrpc":"2.0","id":0,"error":{"code":-32600,"message":"Batch of more than 3 requests are not allowed on free plan"}}"#.to_string()
                    } else {
                        let it: Vec<String> = (0..items)
                            .map(|i| {
                                format!(
                                    r#"{{"jsonrpc":"2.0","id":{i},"result":{{"timestamp":"0x2"}}}}"#
                                )
                            })
                            .collect();
                        format!("[{}]", it.join(","))
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.flush().await;
                });
            }
        });

        let c = RpcClient::new(vec![format!("http://{addr}")]).unwrap();
        // 16, not 200: each narrowing level pays a full retry cycle first (see the note on
        // `batch_is_narrowable`), so a large fixture makes this test minutes long for no extra proof.
        let blocks: Vec<u64> = (1..=16).collect();
        let got = c
            .block_timestamps(&blocks)
            .await
            .expect("a batch-count limit must be narrowed into, not retried at the same width");

        assert_eq!(got.len(), 16, "every block must come back after splitting");
        assert!(
            SMALLEST.load(Ordering::SeqCst) <= 3,
            "it must have narrowed to within the provider's count cap - smallest batch seen was {}",
            SMALLEST.load(Ordering::SeqCst)
        );
    }

    /// A per-item error server: every item of every batch comes back errored, inside an HTTP 200.
    ///
    /// This is the shape #656 observed in the field, and the shape `post_one` cannot see - the
    /// transport succeeded, so the failure only exists once the items are parsed. Returns the bound
    /// address and a counter of how many batch requests the server was asked to serve.
    #[cfg(test)]
    async fn per_item_error_server(
        err_json: &'static str,
    ) -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
        per_item_error_server_holding(err_json, None).await
    }

    /// `hold_width` holds a request of that many items until a second one of the same width has
    /// arrived, or `PEER_WAIT` passes, so a `try_join!` winner cannot finish its descent before its
    /// sibling's request is counted. A sequential descent never sends the sibling while the first is
    /// held, so it still reads as sequential. `None` for tests that only fire one request.
    #[cfg(test)]
    async fn per_item_error_server_holding(
        err_json: &'static str,
        hold_width: Option<usize>,
    ) -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        const PEER_WAIT: std::time::Duration = std::time::Duration::from_secs(5);
        let seen = std::sync::Arc::new(AtomicUsize::new(0));
        let held = std::sync::Arc::new(AtomicUsize::new(0));
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let counter = seen.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = l.accept().await else {
                    return;
                };
                let counter = counter.clone();
                let held = held.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 1 << 20];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]).to_string();
                    let items = req.matches("eth_getBlockByNumber").count();
                    if items == 0 {
                        return;
                    }
                    counter.fetch_add(1, Ordering::SeqCst);
                    if hold_width == Some(items) {
                        held.fetch_add(1, Ordering::SeqCst);
                        let entered = std::time::Instant::now();
                        while held.load(Ordering::SeqCst) < 2 && entered.elapsed() < PEER_WAIT {
                            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                        }
                    }
                    let it: Vec<String> = (0..items)
                        .map(|i| format!(r#"{{"jsonrpc":"2.0","id":{i},"error":{err_json}}}"#))
                        .collect();
                    let body = format!("[{}]", it.join(","));
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.flush().await;
                });
            }
        });
        (format!("http://{addr}"), seen)
    }

    /// **Issue #656, the question it says to answer before changing anything.**
    ///
    /// The field report was six storms of "every item in a **1**-block batch returned an error", and
    /// two opposite fixes hung on which class produced it. The width alone cannot say: a 1-block batch
    /// is either the floor of a 200 → 1 descent *or* a trailing `.chunks(200)` remainder that was one
    /// block wide when it was handed over.
    ///
    /// These two runs are the discriminator, and they differ **only** in the class of the per-item
    /// error. Under a rate limit the descent must never start, so the width reported is the width
    /// requested; under a cap it descends and says what it descended from.
    #[tokio::test]
    async fn a_per_item_rate_limit_reports_its_own_width_and_never_descends() {
        use super::RpcClient;
        use std::sync::atomic::Ordering;

        let (url, seen) = per_item_error_server(
            r#"{"code":429,"message":"Your app has exceeded its compute units per second capacity"}"#,
        )
        .await;
        let c = RpcClient::new(vec![url]).unwrap();
        let err = c
            .block_timestamps(&(1..=8).collect::<Vec<u64>>())
            .await
            .expect_err("every item errored, so the batch cannot succeed");
        let msg = format!("{err:#}");

        assert!(
            msg.contains("class=RateLimited"),
            "the class must be on the line - naming it is the whole point of #656: {msg}"
        );
        assert!(
            msg.contains("8-block") && msg.contains("not narrowed"),
            "a rate limit must be reported at the width it was requested at, never halved: {msg}"
        );
        // One request, not nine: `batch_is_narrowable` refuses to split, so there is no descent at all.
        assert_eq!(
            seen.load(Ordering::SeqCst),
            1,
            "splitting under a rate limit doubles the request count in the wrong direction"
        );
    }

    /// The other half of the discriminator, and a measurement #656 needs in its own right.
    ///
    /// The note on `batch_is_narrowable` says "every level pays a full `TIMESTAMP_ATTEMPTS` cycle with
    /// backoff before it splits". That is true of a *transport* failure, and **false of the per-item
    /// path this test drives**: the response is an HTTP 200, so `post_with_failover` returns `Ok`, the
    /// retry loop breaks on its first attempt, and the failure is only discovered afterwards while
    /// parsing items. The request count below is what proves it - one per level, not four.
    #[tokio::test]
    async fn a_per_item_cap_descends_and_names_the_width_it_came_from() {
        use super::RpcClient;
        use std::sync::atomic::Ordering;

        let (url, seen) = per_item_error_server_holding(
            r#"{"code":-32602,"message":"query returned more than 10000 results"}"#,
            Some(4),
        )
        .await;
        let c = RpcClient::new(vec![url]).unwrap();
        let err = c
            .block_timestamps(&(1..=8).collect::<Vec<u64>>())
            .await
            .expect_err("every item errored at every width, so the descent bottoms out");
        let msg = format!("{err:#}");

        assert!(
            msg.contains("class=Narrowable"),
            "a size cap must classify as Narrowable: {msg}"
        );
        assert!(
            msg.contains("1-block") && msg.contains("narrowed down from 8"),
            "the floor of a descent must say where it descended from, so it cannot be mistaken for a \
             trailing one-block chunk: {msg}"
        );
        // The top-level 8 → {4, 4} split runs its two halves concurrently (`tokio::try_join!`, #728),
        // so both sides of the tree are explored rather than only the leftmost path: 1 (the width-8
        // request) + up to 3 each for the two width-4 halves (4 → 2 → 1 along their own leftmost
        // path) = at most 7.
        //
        // **A range, not an equality, and that is not slack (#735).** `try_join!` cancels the
        // sibling the instant one side returns `Err`. Whether the losing half got all the way down
        // its own path (3 requests) or was cut short (2) is a scheduling question, not a protocol
        // one, and both are correct. Asserting `== 7` made this test fail nine runs in ten on a
        // developer machine while passing on CI, which is a worse outcome than not testing the
        // count at all: `fmt · clippy · test` is a required context, so it reddens `main` at random.
        //
        // **The floor is 5, not 4 (#738).** 4 is the sequential count: width-8 plus the winning
        // half's 4 → 2 → 1 descent without the sibling ever being polled. Under a loaded test
        // runtime the winner's whole descent can finish before the sibling's request reaches the
        // server; a 20 ms pause per response narrowed that race and still lost it under full-suite
        // load (#1283). So the mock holds each width-4 request until its sibling has arrived.
        // The ceiling is what the note on `batch_is_narrowable` gets wrong: a per-item
        // failure is an HTTP 200, so the retry loop breaks on its first attempt and each level costs
        // **one** request, not `TIMESTAMP_ATTEMPTS`. Were that wrong, the count would be a multiple
        // of four and land far outside this range.
        let n = seen.load(Ordering::SeqCst);
        assert!(
            (5..=7).contains(&n),
            "a per-item error costs one request per level and never enters the retry loop, so the \
             concurrent descent is 5..=7 requests (#728); \
             got {n}, and a full retry cycle would be {}",
            7 * super::TIMESTAMP_ATTEMPTS
        );
    }

    /// The exclusions are deliberate: splitting an unauthorised request yields two unauthorised
    /// requests, and splitting under a rate limit doubles the request count in the wrong direction.
    #[test]
    fn auth_and_rate_limits_are_not_narrowed() {
        use super::{batch_is_narrowable, ClassifiedError, FailureClass};
        let classified = |c: FailureClass, d: String| {
            anyhow::Error::new(ClassifiedError {
                class: c,
                detail: d,
            })
        };
        let terminal = classified(FailureClass::Terminal, "HTTP 401".into());
        let limited = classified(
            FailureClass::RateLimited { retry_after: None },
            "HTTP 429".into(),
        );
        assert!(!batch_is_narrowable(&terminal));
        assert!(!batch_is_narrowable(&limited));

        // Everything else is worth a halving - including errors naming nothing about size.
        let odd = classified(
            FailureClass::Transient,
            "Batch of more than 3 requests".into(),
        );
        assert!(batch_is_narrowable(&odd));
    }

    /// **#656, fix mechanism.** Proves the parallel top-level split actually runs the two halves
    /// concurrently, asserting on concurrency directly rather than on wall-clock elapsed time.
    ///
    /// An earlier version of this test measured elapsed time against a threshold (sequential ceiling
    /// 30ms, parallel target <21ms - a 2ms/RTT-wide margin) and reded on a loaded CI runner at
    /// 24.18ms: a busy runner and a broken parallelisation produce the same symptom, so a stopwatch
    /// cannot tell them apart. What the flag actually changes is **how many requests are in flight at
    /// once**, not how long anything takes - so that is what this asserts, via a high-water-mark
    /// counter in the mock server that is independent of scheduler speed.
    #[tokio::test]
    async fn parallel_top_level_split_runs_two_requests_concurrently() {
        use super::RpcClient;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        // Runs one `fetch_timestamp_batch(blocks, false, parallel)` call directly - bypassing
        // `block_timestamps`' hardcoded `true` - so both the `true` and `false` paths are exercised
        // here rather than only the one production wires up.
        async fn max_in_flight(parallel: bool) -> usize {
            // When each request was inside the server. Concurrency then becomes a question about
            // these intervals rather than about the instant a counter happened to be read.
            // Entry recorded the moment a request arrives, exit filled in when it is answered - or
            // never, for a request the client abandoned. An open entry is a request still in
            // flight, which is exactly what the count below needs it to be.
            type Intervals = Vec<(std::time::Instant, Option<std::time::Instant>)>;
            static INTERVALS: std::sync::Mutex<Intervals> = std::sync::Mutex::new(Vec::new());
            // How many half-sized requests have entered the server so far in this leg; what a held
            // half watches for its peer. `HALF` is the size of one half of `blocks` below.
            static HALVES_ENTERED: std::sync::atomic::AtomicUsize =
                std::sync::atomic::AtomicUsize::new(0);
            const HALF: usize = 4;
            INTERVALS.lock().unwrap().clear();
            HALVES_ENTERED.store(0, std::sync::atomic::Ordering::SeqCst);
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = l.local_addr().unwrap();
            tokio::spawn(async move {
                loop {
                    let Ok((mut sock, _)) = l.accept().await else {
                        return;
                    };
                    tokio::spawn(async move {
                        let mut buf = vec![0u8; 1 << 20];
                        let n = sock.read(&mut buf).await.unwrap_or(0);
                        let req = String::from_utf8_lossy(&buf[..n]).to_string();
                        let n_items = req.matches("eth_getBlockByNumber").count();
                        // **Record when each request was inside the server, and ask whether any two
                        // overlapped** (#1036).
                        //
                        // It began as a flat 20 ms sleep plus a sampled `MAX_IN_FLIGHT` counter,
                        // which made the assertion a race the test had to win: under load the first
                        // request can finish before the second is dispatched, the counter reads 1,
                        // and a test about concurrency fails for want of a scheduler. It did, twice,
                        // at load averages 10.7 and 18.4, while passing in isolation and on `main`.
                        //
                        // Two later attempts were worse. Polling the counter with a deadline still
                        // let one side skip while the other waited (review of #1036). Blocking on a
                        // real `Barrier` **deadlocks the property it measures**: holding request A in
                        // the server stops the client dispatching B, so the barrier never trips and a
                        // genuinely concurrent client looks sequential - measured, not theorised.
                        //
                        // Overlap of *recorded intervals* has neither problem. Nothing blocks the
                        // client, and the answer does not depend on when anything is sampled - only
                        // on whether two requests were actually inside the server at the same time,
                        // which is the property being asserted.
                        //
                        // What that version still had was a **fixed 50 ms hold** to give each
                        // interval width, and a fixed hold is a race with a wider margin, not the
                        // absence of one: on a loaded scheduler the second request can take longer
                        // than 50 ms to reach the server, the first has already left, and the mark
                        // reads 1. It did, in two of three full parallel `cargo test --lib` runs on
                        // a 2026-09-05 macOS box, on branches that do not touch this file (#1155).
                        //
                        // So the hold is now **until the peer has entered, or a deadline**, and it
                        // applies to the two requests that are meant to be concurrent and to no
                        // other. The descent this server provokes is: the whole eight-block batch
                        // fails alone, then the two four-block halves go out (together under
                        // `parallel=true`, one after the other under `false`), then each half
                        // descends serially to twos and ones. Only the halves can ever overlap, and
                        // the server can tell a half by its size. Holding anything else waits for a
                        // peer that by construction cannot arrive until the held request returns -
                        // which is what the `Barrier` above ran into, and what a first cut of this
                        // version did too, holding the eight-block batch for the full deadline and
                        // reading 1 every time.
                        //
                        // In the parallel leg the second half's arrival releases the first, so the
                        // first interval necessarily contains the second's entry and the overlap is
                        // 2 by construction, whatever the scheduler is doing, as long as the peer
                        // turns up inside the deadline. In the sequential leg no peer comes while a
                        // half is held - that is the property - so it waits out the deadline, and
                        // the two intervals are disjoint. The deadline is the only wall-clock number
                        // left and it is on the safe side: a slow peer makes the parallel leg wait
                        // longer, not read wrong, unless it is slower than a second and a half. The
                        // cost is the sequential leg, which pays the deadline once: the held half
                        // descends to a one-block failure and the client gives up before the other
                        // half is ever dispatched.
                        //
                        // Entries are recorded **on arrival**, exits when answered, because the
                        // client does not wait for the held half: the released half descends to a
                        // one-block failure in three round trips, `try_join!` returns that error and
                        // drops the held half's request, and the test computes its answer while the
                        // held half is still inside its poll. Recorded at exit, that half's interval
                        // did not exist yet and the parallel leg read 1 - measured, not theorised, on
                        // the first cut of this version. Recorded at entry, it is an open interval
                        // that contains the peer's arrival, whatever happens to it afterwards.
                        const PEER_WAIT: std::time::Duration =
                            std::time::Duration::from_millis(1500);
                        let entered = std::time::Instant::now();
                        let slot = {
                            let mut iv = INTERVALS.lock().unwrap();
                            iv.push((entered, None));
                            iv.len() - 1
                        };
                        if n_items == HALF {
                            HALVES_ENTERED.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            while HALVES_ENTERED.load(std::sync::atomic::Ordering::SeqCst) < 2
                                && entered.elapsed() < PEER_WAIT
                            {
                                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                            }
                        }
                        INTERVALS.lock().unwrap()[slot].1 = Some(std::time::Instant::now());
                        let items: Vec<String> = (0..n_items)
                            .map(|i| format!(
                                r#"{{"jsonrpc":"2.0","id":{i},"error":{{"code":-32000,"message":"requested block is not available on this node"}}}}"#
                            ))
                            .collect();
                        let body = format!("[{}]", items.join(","));
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{}",
                            body.len(), body
                        );
                        let _ = sock.write_all(resp.as_bytes()).await;
                        let _ = sock.flush().await;
                    });
                }
            });
            let c = RpcClient::new(vec![format!("http://{addr}")]).unwrap();
            let blocks: Vec<u64> = (1..=8).collect();
            assert_eq!(
                blocks.len(),
                2 * HALF,
                "the server recognises a half by its size"
            );
            let _ = c.fetch_timestamp_batch(&blocks, false, parallel).await;

            // The most requests in flight at any one moment, computed from the record - so it
            // cannot miss an overlap by looking at the wrong time. A request is in flight at an
            // instant if it had entered and had not yet been answered; one never answered is in
            // flight from its entry onwards. Closed at both ends, so a request answered at once
            // still counts as in flight at its own entry.
            let iv = INTERVALS.lock().unwrap().clone();
            iv.iter()
                .map(|(a_in, _)| {
                    iv.iter()
                        .filter(|(b_in, b_out)| {
                            b_in <= a_in && b_out.is_none_or(|b_out| *a_in <= b_out)
                        })
                        .count()
                })
                .max()
                .unwrap_or(0)
        }

        assert_eq!(
            max_in_flight(true).await,
            2,
            "parallel=true must run the top-level split's two halves concurrently"
        );
        assert_eq!(
            max_in_flight(false).await,
            1,
            "parallel=false must never have more than one request in flight at a time"
        );
    }
}

#[cfg(test)]
mod rfc0036_tests {
    use super::*;

    /// `-32005` is also what Infura-style endpoints put on a result-count cap. Read as a throttle it
    /// was retried at the same width for good: rpc.mevblocker.io, 2026-10-01, body verbatim.
    #[test]
    fn a_result_cap_under_the_rate_limit_code_narrows_to_the_range_it_names() {
        let mevblocker = serde_json::json!({
            "code": -32005,
            "data": {"from": "0x121FF8B", "limit": 10000, "to": "0x12206F0"},
            "message": "query returned more than 10000 results. Try with this block range [0x121FF8B, 0x12206F0]."
        });
        let class = classify_rpc_error(&mevblocker);
        let FailureClass::Narrowable { suggested, .. } = class else {
            panic!("a result cap must classify as Narrowable, got {class:?}");
        };
        assert_eq!(suggested, Some((0x121FF8B, 0x12206F0)));

        // The bare code, and the code beside the one size phrase a throttle also uses, stay throttles.
        for msg in ["limit exceeded", "daily request count exceeded"] {
            let bare = serde_json::json!({"code": -32005, "message": msg});
            assert!(
                matches!(classify_rpc_error(&bare), FailureClass::RateLimited { .. }),
                "{msg}"
            );
        }
    }

    /// A provider that says **when** to come back is honoured instead of guessed at (#361).
    ///
    /// The payload is the one measured against Chainstack on 2026-08-07, verbatim from the issue.
    /// Go duration syntax, so the unit is a suffix and the value is fractional.
    #[test]
    fn a_providers_own_retry_hint_is_parsed_from_the_error_body() {
        let chainstack = serde_json::json!({
            "code": -32005,
            "message": "You've exceeded the RPS limit available on the current plan",
            "data": {"try_again_in": "560.270157ms"}
        });
        let class = classify_rpc_error(&chainstack);
        let FailureClass::RateLimited { retry_after } = class else {
            panic!("a rate limit must classify as RateLimited, got {class:?}");
        };
        let hint = retry_after.expect("the provider named a time; it must not be discarded");
        // Milliseconds, not seconds: reading `560.270157ms` as 560s would stall a backfill for nine
        // minutes on what is a half-second pause.
        assert!(
            hint >= Duration::from_millis(560) && hint < Duration::from_millis(561),
            "expected ~560ms, got {hint:?}"
        );
    }

    /// Every unit shape a provider might send, and every shape that must be refused.
    ///
    /// Refusal matters as much as parsing: an unparseable hint has to fall back to our own pacing,
    /// not to zero. A `Some(0s)` here would turn a rate limit into a hot loop against the limiter.
    #[test]
    fn retry_hints_parse_by_unit_and_refuse_nonsense() {
        for (raw, expected_ms) in [
            ("560.270157ms", 560),
            ("1s", 1_000),
            ("250ms", 250),
            ("2m", 120_000),
            ("1500ns", 0),
            ("  3s  ", 3_000),
            // Bare number is seconds, matching `Retry-After`.
            ("5", 5_000),
            // Go composite durations: the provider said `1m30s`, not `90s`.
            ("1m30s", 90_000),
            ("2m30s", 150_000),
            ("1h30m", 5_400_000),
            ("1h30m15s", 5_415_000),
            ("2h0m0s", 7_200_000),
            ("1h500ms", 3_600_500),
            ("1m30.5s", 90_500),
        ] {
            let got = parse_retry_hint(raw).unwrap_or_else(|| panic!("{raw} must parse"));
            assert_eq!(got.as_millis() as u64, expected_ms, "{raw}");
        }
        for raw in [
            "",
            "soon",
            "-1s",
            "NaN",
            "1 fortnight",
            "1e400s",
            "1m-5s",
            "ms30s",
        ] {
            assert!(
                parse_retry_hint(raw).is_none(),
                "{raw:?} is not a duration we understand - it must fall back to our own pacing"
            );
        }
    }

    /// An absurd hint is capped rather than obeyed, so a backfill stalls loudly (#361).
    #[test]
    fn an_absurd_retry_hint_is_capped() {
        let none = Duration::ZERO;
        let hour = Duration::from_secs(3600);
        assert_eq!(
            clamp_retry_hint(hour, none),
            MAX_RETRY_HINT,
            "obeying an hour-long hint would park a backfill with nothing to explain the silence"
        );
        // Anything within the cap passes through untouched - the provider knows its own limiter.
        let modest = Duration::from_millis(560);
        assert_eq!(clamp_retry_hint(modest, none), modest);
    }

    /// A hint may only ever make us wait **longer** than our own pacing, never less (#361).
    ///
    /// Without the floor, `Retry-After: 0` - which proxies and CDNs do send - parses to `Some(0s)`,
    /// passes the cap untouched, and *replaces* the caller's backoff, so we would retry with no
    /// pacing at all precisely while a limiter was telling us to slow down.
    #[test]
    fn a_retry_hint_can_never_undercut_our_own_pacing() {
        let ours = Duration::from_millis(250);
        for zero in ["0s", "0", "0ms", "0ns"] {
            let hint = parse_retry_hint(zero).expect("a parseable zero is still a parse");
            assert_eq!(
                clamp_retry_hint(hint, ours),
                ours,
                "{zero:?} must floor to our own pacing, not turn a rate limit into a hot loop"
            );
        }
        // A hint shorter than our pacing but non-zero is the same hazard, less obviously.
        assert_eq!(clamp_retry_hint(Duration::from_millis(1), ours), ours);
        // The floor must not become a floor on everything: a longer hint still wins.
        let longer = Duration::from_millis(900);
        assert_eq!(clamp_retry_hint(longer, ours), longer);
        // Both bounds at once: capped from above, floored from below.
        assert_eq!(
            clamp_retry_hint(Duration::from_secs(3600), ours),
            MAX_RETRY_HINT
        );
    }

    #[tokio::test(start_paused = true)]
    async fn retry_pause_without_an_observer_really_sleeps() {
        let start = tokio::time::Instant::now();
        retry_pause(Duration::from_secs(5)).await;
        assert_eq!(start.elapsed(), Duration::from_secs(5));
    }

    /// The hint is actually **wired to the pause** - the half of #361 the parser tests do not reach.
    ///
    /// Deleting the honouring at both call sites, leaving parser, cap and classifier intact, left the
    /// suite at 488 passed / 0 failed: the entire behavioural delta was invisible to its own tests.
    /// That is our most-repeated failure - a criterion phrased as the absence of an effect passes
    /// trivially when the mechanism is missing - so this asserts the effect instead.
    ///
    /// Observe the requested pauses, not elapsed time (#1454). Paused Tokio time can advance through
    /// reqwest's timeouts while real sockets wait on the OS. Two such runs do not cancel that noise.
    /// The request, header parsing and both retry loops remain real; only their sleeps are recorded.
    #[tokio::test]
    async fn a_provider_retry_hint_actually_lengthens_the_pause() {
        use axum::{http::StatusCode, response::IntoResponse, routing::post, Router};

        async fn hinted() -> impl IntoResponse {
            (
                StatusCode::TOO_MANY_REQUESTS,
                [("retry-after", "5")],
                "rate limited",
            )
        }
        async fn bare() -> impl IntoResponse {
            (StatusCode::TOO_MANY_REQUESTS, "rate limited")
        }
        async fn pauses_for(app: Router) -> Vec<Duration> {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let _ = axum::serve(listener, app).await;
            });
            let client = RpcClient::new(vec![format!("http://{addr}/")]).unwrap();
            let pauses = RETRY_PAUSES
                .scope(std::cell::RefCell::new(Vec::new()), async {
                    client
                        .block_headers(&[1])
                        .await
                        .expect_err("a permanently rate-limited endpoint must exhaust its rounds");
                    assert_eq!(client.requests.load(Ordering::Relaxed), 32);
                    RETRY_PAUSES.with(|pauses| pauses.borrow().clone())
                })
                .await;
            server.abort();
            let _ = server.await;
            pauses
        }

        let with_hint = pauses_for(
            Router::new()
                .route("/", post(hinted))
                .route("/{*rest}", post(hinted)),
        )
        .await;
        let without_hint = pauses_for(
            Router::new()
                .route("/", post(bare))
                .route("/{*rest}", post(bare)),
        )
        .await;

        // Eight rounds of four inner attempts, with seven outer pauses between rounds.
        assert_eq!(with_hint, vec![Duration::from_secs(5); 39]);
        let mut expected = Vec::new();
        for round in 1..=8 {
            expected.extend([200, 400, 600, 800].map(Duration::from_millis));
            if round < 8 {
                expected.push(Duration::from_millis(250 * round));
            }
        }
        // Without a hint the endpoint rests 1s, 2s, 4s… up to the cooldown (#1853), each longer than
        // the loop's own pause, so the client waits out the remainder: the loop's pauses still appear
        // in order, and the 31 gaps between requests add up to the rests, plus the final 800ms.
        let mut own = expected.iter().peekable();
        for p in &without_hint {
            if own.peek() == Some(&p) {
                own.next();
            }
        }
        assert!(own.next().is_none(), "{without_hint:?}");
        let rests: Duration = (0..31)
            .map(|n| Duration::from_millis((1_000u64 << n.min(16)).min(ENDPOINT_COOLDOWN_MS)))
            .sum::<Duration>()
            + Duration::from_millis(800);
        let total: Duration = without_hint.iter().sum();
        assert!(
            total <= rests && total > rests - Duration::from_secs(1),
            "{total:?} against {rests:?}: {without_hint:?}"
        );
    }

    /// A rate limit that carries no hint stays `None`, so the caller keeps its own pacing. This is
    /// the common case: most providers say nothing, and inventing a number for them would be the
    /// same guess this change removes.
    #[test]
    fn a_rate_limit_without_a_hint_carries_none() {
        let bare = serde_json::json!({"code": -32005, "message": "rate limit exceeded"});
        assert_eq!(
            classify_rpc_error(&bare),
            FailureClass::RateLimited { retry_after: None }
        );
        // A `data` block that exists but names something else must not be mined for a number.
        let unrelated = serde_json::json!({"code": 429, "message": "too many requests", "data": {"plan": "free"}});
        assert_eq!(
            classify_rpc_error(&unrelated),
            FailureClass::RateLimited { retry_after: None }
        );
    }

    /// A rate limit delivered **inside** a JSON-RPC error body must classify as `RateLimited`, not
    /// `Transient`.
    ///
    /// This is the bug that cost three wrong diagnoses on OBIB case 3. Alchemy answers HTTP 200 and
    /// puts the throttle in each batch *item*: `{"code":429,"message":"Your app has exceeded its
    /// compute units per second capacity"}`. Classified `Transient`, `batch_is_narrowable` returns
    /// true and the batch is split - doubling the request count against a per-second request limit,
    /// which is the one response guaranteed to make it worse. It split all the way to a 1-block batch
    /// before giving up.
    #[test]
    fn a_rate_limit_inside_the_error_body_is_not_narrowable() {
        let alchemy = serde_json::json!({
            "code": 429,
            "message": "Your app has exceeded its compute units per second capacity. If you have \
                        retries enabled, you can safely ignore this message."
        });
        assert_eq!(
            classify_rpc_error(&alchemy),
            FailureClass::RateLimited { retry_after: None }
        );

        // By message alone too, for a provider that does not set the numeric code.
        let by_message = serde_json::json!({"code": -32000, "message": "rate limit exceeded"});
        assert_eq!(
            classify_rpc_error(&by_message),
            FailureClass::RateLimited { retry_after: None }
        );

        // Chainstack: neither a 429 nor any phrase Alchemy uses. Matching one provider's spelling is
        // how this bug survives a provider switch, so both the code and the wording are covered.
        let chainstack = serde_json::json!({
            "code": -32005,
            "message": "You've exceeded the RPS limit available on the current plan. Learn more how \
                        to increase the limit, visit https://docs.chainstack.com/docs/pricing"
        });
        assert_eq!(
            classify_rpc_error(&chainstack),
            FailureClass::RateLimited { retry_after: None }
        );

        // And the consequence that actually matters: never split under one.
        let err = anyhow::Error::new(ClassifiedError {
            class: FailureClass::RateLimited { retry_after: None },
            detail: "429".into(),
        });
        assert!(
            !batch_is_narrowable(&err),
            "splitting under a rate limit doubles the request count in the wrong direction"
        );
    }

    /// eth.drpc.org's answer to any getLogs below its pruning horizon, measured 2026-10-01 (#1607).
    const DRPC_PRUNED: &str = r#"{"id":1,"jsonrpc":"2.0","error":{"message":"Unknown state. First available state is 1","code":27}}"#;
    /// eth-pokt.nodies.app's throttle as #761 recorded it; #1607's log elides the message's tail.
    const NODIES_THROTTLED: &str = r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32005,"message":"Rate limit exceeded on Nodies public endpoints. For higher limits, create a free account"}}"#;
    /// eth-pokt.nodies.app's answer to an 80-block getLogs, measured 2026-10-01.
    const NODIES_CAPPED: &str = r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32001,"message":"Block range too large: maximum allowed is 50 blocks on your current plan. Upgrade your subscription at https://nodies.app/pricing for larger ranges."}}"#;

    /// An endpoint answering every request with `status` and `body`, counting the requests.
    async fn answering(
        status: u16,
        body: &'static str,
    ) -> (
        String,
        tokio::task::JoinHandle<()>,
        std::sync::Arc<AtomicU64>,
    ) {
        use axum::{extract::State, http::StatusCode, routing::post, Router};
        use std::sync::Arc;
        let hits = Arc::new(AtomicU64::new(0));
        let app = Router::new()
            .route(
                "/",
                post(move |State(hits): State<Arc<AtomicU64>>| async move {
                    hits.fetch_add(1, Ordering::Relaxed);
                    (
                        StatusCode::from_u16(status).unwrap(),
                        [("content-type", "application/json")],
                        body,
                    )
                }),
            )
            .with_state(hits.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}/"), handle, hits)
    }

    /// #1607: the README demo's pool, one endpoint pruned and the other throttled. Every attempt
    /// reached both, yet the error carried only whichever was tried last, so the log repeated a 429
    /// and nothing said the other endpoint could never serve the range. The throttle must stay the
    /// verdict, so the caller still retries it, and the pruned endpoint and the remedy must be named.
    #[tokio::test]
    async fn a_pruned_endpoint_beside_a_throttled_one_is_named_with_the_remedy() {
        let (pruned, hp, pruned_hits) = answering(400, DRPC_PRUNED).await;
        let (throttled, ht, throttled_hits) = answering(429, NODIES_THROTTLED).await;
        for urls in [
            vec![pruned.clone(), throttled.clone()],
            vec![throttled.clone(), pruned.clone()],
        ] {
            let c = RpcClient::new(urls).unwrap();
            for _ in 0..3 {
                let err = c
                    .get_logs(&["0xa0b8".into()], &[], 6_082_525, 6_082_604)
                    .await
                    .unwrap_err();
                let text = format!("{err:#}");
                assert!(
                    matches!(class_of(&err), Some(FailureClass::RateLimited { .. })),
                    "the throttle is the only thing waiting can fix: {text}"
                );
                assert!(
                    text.contains(&redact_url(&pruned)),
                    "the pruned endpoint is not named: {text}"
                );
                assert!(
                    text.contains("--rpc") && text.contains("rpc_urls"),
                    "the remedy is not named: {text}"
                );
            }
        }
        assert!(pruned_hits.load(Ordering::Relaxed) >= 6);
        // Once per client: a 429 is left to cool while another endpoint can still be asked (#1853).
        assert_eq!(throttled_hits.load(Ordering::Relaxed), 2);
        hp.abort();
        ht.abort();
    }

    /// The same masking with today's Nodies answer: its cap is the one narrowing can satisfy, and
    /// when the pruned endpoint was tried last its 400 replaced the cap, so the window never shrank.
    #[tokio::test]
    async fn a_pruned_endpoint_does_not_hide_another_endpoints_cap() {
        let (pruned, hp, _) = answering(400, DRPC_PRUNED).await;
        let (capped, hc, _) = answering(200, NODIES_CAPPED).await;
        for urls in [
            vec![pruned.clone(), capped.clone()],
            vec![capped.clone(), pruned.clone()],
        ] {
            let c = RpcClient::new(urls).unwrap();
            for _ in 0..3 {
                let err = c
                    .get_logs(&["0xa0b8".into()], &[], 6_082_525, 6_082_604)
                    .await
                    .unwrap_err();
                assert!(
                    crate::chunker::is_result_too_large(&err),
                    "the cap was lost: {err:#}"
                );
            }
        }
        hp.abort();
        hc.abort();
    }

    /// #1853: a 429 tried after the capped endpoint used to be the verdict, so the window never
    /// narrowed and the same range went round for as long as the run lasted.
    #[tokio::test]
    async fn a_throttled_endpoint_does_not_hide_another_endpoints_cap() {
        let (throttled, ht, _) = answering(429, NODIES_THROTTLED).await;
        let (capped, hc, _) = answering(200, NODIES_CAPPED).await;
        for urls in [
            vec![throttled.clone(), capped.clone()],
            vec![capped.clone(), throttled.clone()],
        ] {
            let err = RpcClient::new(urls)
                .unwrap()
                .get_logs(&["0xa0b8".into()], &[], 6_082_525, 6_082_604)
                .await
                .unwrap_err();
            assert!(
                crate::chunker::is_result_too_large(&err),
                "the cap was lost: {err:#}"
            );
        }
        ht.abort();
        hc.abort();
    }

    /// The batch path's verdict also speaks for the endpoint it left to cool: once the throttled one
    /// rests, the pruned one alone must not report that no endpoint keeps the history.
    #[tokio::test]
    async fn a_batch_left_to_a_pruned_endpoint_still_reports_the_throttle() {
        let (pruned, hp, _) = answering(200, DRPC_PRUNED).await;
        let (throttled, ht, _) = answering(429, NODIES_THROTTLED).await;
        let c = RpcClient::new(vec![pruned, throttled]).unwrap();
        let batch = serde_json::json!([{"jsonrpc": "2.0", "id": 0, "method": "eth_blockNumber"}]);
        for _ in 0..3 {
            let err = c.raw_batch(&batch).await.unwrap_err();
            assert!(
                matches!(class_of(&err), Some(FailureClass::RateLimited { .. })),
                "{err:#}"
            );
        }
        hp.abort();
        ht.abort();
    }

    /// A pool that is all resting waits for the soonest, and an hour's `Retry-After` is held to the cap.
    #[tokio::test]
    async fn a_pool_resting_on_a_long_retry_after_waits_no_longer_than_the_cap() {
        use axum::{http::StatusCode, response::IntoResponse, routing::post, Router};
        async fn hour() -> impl IntoResponse {
            (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "3600")], "")
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, Router::new().route("/", post(hour))).await;
        });
        let c = RpcClient::new(vec![format!("http://{addr}/")]).unwrap();
        let pauses = RETRY_PAUSES
            .scope(std::cell::RefCell::new(Vec::new()), async {
                assert!(c.block_number().await.is_err());
                assert!(c.block_number().await.is_err());
                RETRY_PAUSES.with(|p| p.borrow().clone())
            })
            .await;
        server.abort();
        assert_eq!(c.request_count(), 2);
        assert_eq!(pauses.len(), 1, "{pauses:?}");
        assert!(
            pauses[0] <= MAX_RETRY_HINT && pauses[0] > MAX_RETRY_HINT - Duration::from_secs(5),
            "{pauses:?}"
        );
    }

    /// A lone endpoint answering 429 with no hint, per request in turn: `true` is a 429, `false` an
    /// answer. Returns the waits the client recorded across one call per entry.
    async fn lone_endpoint_waits(script: &'static [bool]) -> Vec<Duration> {
        use axum::{
            extract::State, http::StatusCode, response::IntoResponse, routing::post, Router,
        };
        use std::sync::Arc;
        let next = Arc::new(AtomicUsize::new(0));
        let app = Router::new()
            .route(
                "/",
                post(move |State(next): State<Arc<AtomicUsize>>| async move {
                    let n = next.fetch_add(1, Ordering::SeqCst);
                    if script[n.min(script.len() - 1)] {
                        (StatusCode::TOO_MANY_REQUESTS, "").into_response()
                    } else {
                        axum::Json(serde_json::json!({"jsonrpc":"2.0","id":1,"result":"0x10"}))
                            .into_response()
                    }
                }),
            )
            .with_state(next);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let c = RpcClient::new(vec![format!("http://{addr}/")]).unwrap();
        let waits = RETRY_PAUSES
            .scope(std::cell::RefCell::new(Vec::new()), async {
                for &throttled in script {
                    assert_eq!(c.block_number().await.is_err(), throttled);
                }
                RETRY_PAUSES.with(|p| p.borrow().clone())
            })
            .await;
        server.abort();
        assert_eq!(c.request_count(), script.len() as u64);
        waits
    }

    fn about(waits: &[Duration], want: &[u64]) -> bool {
        waits.len() == want.len()
            && waits.iter().zip(want).all(|(w, &s)| {
                let s = Duration::from_secs(s);
                *w <= s && *w > s - Duration::from_millis(500)
            })
    }

    /// #1853: a lone endpoint that 429s without a hint is asked again after 1s, then 2s, not after
    /// the 30s cooldown, and an answer starts the doubling over.
    #[tokio::test]
    async fn a_lone_endpoint_without_a_hint_rests_one_second_then_two_and_an_answer_resets_it() {
        let waits = lone_endpoint_waits(&[true, true, false, true, false]).await;
        assert!(about(&waits, &[1, 2, 1]), "{waits:?}");
    }

    /// The doubling stops at the ordinary cooldown.
    #[tokio::test]
    async fn the_doubling_rest_stops_at_the_cooldown() {
        let waits = lone_endpoint_waits(&[true; 8]).await;
        assert!(about(&waits, &[1, 2, 4, 8, 16, 30, 30]), "{waits:?}");
    }

    /// With every endpoint resting, the wait ends when the soonest rest does, and only the endpoints
    /// whose rest is over are asked: one resting 16s is not asked when one resting 1s comes free.
    #[tokio::test]
    async fn a_pool_waiting_out_its_rests_asks_only_the_endpoints_that_are_free() {
        use axum::{
            extract::State, http::StatusCode, response::IntoResponse, routing::post, Router,
        };
        use std::sync::Arc;
        async fn serve(retry_after: Option<&'static str>) -> (String, Arc<AtomicUsize>) {
            let hits = Arc::new(AtomicUsize::new(0));
            let app = Router::new()
                .route(
                    "/",
                    post(move |State(hits): State<Arc<AtomicUsize>>| async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        let mut resp = (StatusCode::TOO_MANY_REQUESTS, "").into_response();
                        if let Some(secs) = retry_after {
                            resp.headers_mut()
                                .insert("retry-after", secs.parse().unwrap());
                        }
                        resp
                    }),
                )
                .with_state(hits.clone());
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move {
                let _ = axum::serve(listener, app).await;
            });
            (format!("http://{addr}/"), hits)
        }
        let (short, short_hits) = serve(None).await;
        let (long, long_hits) = serve(Some("16")).await;
        let c = RpcClient::new(vec![short, long]).unwrap();
        let pauses = RETRY_PAUSES
            .scope(std::cell::RefCell::new(Vec::new()), async {
                assert!(c.block_number().await.is_err());
                assert!(c.block_number().await.is_err());
                RETRY_PAUSES.with(|p| p.borrow().clone())
            })
            .await;
        assert!(about(&pauses, &[1]), "{pauses:?}");
        assert_eq!(
            (
                short_hits.load(Ordering::SeqCst),
                long_hits.load(Ordering::SeqCst)
            ),
            (2, 1),
            "the 16s rest was cut short"
        );
    }

    /// When every endpoint is pruned no retry can help, so the verdict says so, names them all, and
    /// is never mistaken for a cap.
    #[tokio::test]
    async fn a_pool_of_pruned_endpoints_has_no_history_to_offer() {
        let (a, ha, _) = answering(400, DRPC_PRUNED).await;
        let (b, hb, _) = answering(200, DRPC_PRUNED).await;
        let c = RpcClient::new(vec![a.clone(), b.clone()]).unwrap();
        let err = c
            .get_logs(&["0xa0b8".into()], &[], 6_082_525, 6_082_604)
            .await
            .unwrap_err();
        let text = format!("{err:#}");
        assert_eq!(
            class_of(&err),
            Some(FailureClass::HistoryUnavailable),
            "{text}"
        );
        assert!(!crate::chunker::is_result_too_large(&err), "{text}");
        for url in [&a, &b] {
            assert!(text.contains(&redact_url(url)), "{text}");
        }
        assert!(
            text.contains("--rpc") && text.contains("Unknown state"),
            "{text}"
        );
        ha.abort();
        hb.abort();
    }

    /// A genuine size refusal must still narrow - the fix above must not swallow the case the
    /// narrowing path exists for. `limit exceeded` sits in NARROWABLE and could plausibly have been
    /// claimed by a rate-limit substring match.
    #[test]
    fn a_size_refusal_still_narrows() {
        let too_big = serde_json::json!({"code": -32602, "message": "query returned more than 10000 results"});
        assert!(
            matches!(
                classify_rpc_error(&too_big),
                FailureClass::Narrowable { .. }
            ),
            "a result-cap refusal is the case narrowing exists for"
        );
    }

    /// The getLogs refusals the site's error pages quote, as the public endpoints answered them on
    /// 2026-11-17. Each page says nuthatch narrows the range for its error; this is what holds it to that.
    #[tokio::test]
    async fn the_refusals_the_error_pages_quote_narrow() {
        const REFUSALS: &[(u16, &str)] = &[
            // rpc.mevblocker.io
            (
                200,
                r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32005,"message":"query returned more than 10000 results. Try with this block range [0x1934111, 0x1934176].","data":{"from":"0x1934111","limit":10000,"to":"0x1934176"}}}"#,
            ),
            // gateway.tenderly.co/public/mainnet
            (
                200,
                r#"{"id":1,"jsonrpc":"2.0","error":{"code":-32602,"message":"invalid params","data":"Query returned more than 20000 results. Try with this block range [0x1934111, 0x193524e]."}}"#,
            ),
            // polygon-bor-rpc.publicnode.com
            (
                200,
                r#"{"jsonrpc":"2.0","error":{"code":-32701,"message":"exceed maximum block range: 10000"},"id":1}"#,
            ),
            // cloudflare-eth.com
            (
                200,
                r#"{"jsonrpc":"2.0","error":{"code":-32047,"message":"Invalid eth_getLogs request. 'fromBlock'-'toBlock' range too large. Max range: 800"},"id":1}"#,
            ),
            // eth.drpc.org
            (
                400,
                r#"{"id":1,"jsonrpc":"2.0","error":{"message":"ranges over 10000 blocks are not supported on free plan","code":35}}"#,
            ),
            // 1rpc.io/eth
            (
                200,
                r#"{"jsonrpc":"2.0","error":{"code":-32602,"message":"eth_getLogs is limited to 0 - 50 blocks range"},"id":1}"#,
            ),
            // rpc.flashbots.net
            (
                400,
                r#"{"jsonrpc":"2.0","error":{"code":-32602,"message":"block range greater than 2000 max"},"id":1}"#,
            ),
            // mainnet.optimism.io
            (
                413,
                r#"{"jsonrpc":"2.0","error":{"code":-32614,"message":"eth_getLogs is limited to a 10,000 range"},"id":1}"#,
            ),
            // api.avax.network
            (
                200,
                r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"block range too large: total block range in this request exceeds the maximum of 100 blocks"}}"#,
            ),
            // forno.celo.org
            (
                400,
                r#"{"jsonrpc":"2.0","error":{"code":-32602,"message":"query exceeds range, retry smaller (max block range 5000, got 20000)"},"id":1}"#,
            ),
            // rpc.linea.build
            (
                200,
                r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"range 20000 exceeds limit of 10000"}}"#,
            ),
            // Infura's documented timeout, which shares -32005 with its throttle.
            (
                200,
                r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32005,"message":"query timeout exceeded"}}"#,
            ),
            // rpc.mantle.xyz
            (
                400,
                r#"{"jsonrpc":"2.0","error":{"code":-32602,"message":"block range greater than 10000 max"},"id":1}"#,
            ),
            // mainnet.unichain.org
            (
                400,
                r#"{"jsonrpc":"2.0","error":{"code":-32602,"message":"block range greater than 1000 max"},"id":1}"#,
            ),
            // rpc.hyperliquid.xyz/evm
            (
                200,
                r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"query exceeds max block range 1000"}}"#,
            ),
            // eth-pokt.nodies.app
            (
                200,
                r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32001,"message":"Block range too large: maximum allowed is 50 blocks on your current plan. Upgrade your subscription at https://nodies.app/pricing for larger ranges."}}"#,
            ),
            // Alchemy, as measured for ALCHEMY_400_BODY: the "Log response size exceeded" page.
            (
                400,
                r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"Log response size exceeded. You can make eth_getLogs requests with up to a 10,000 block range and no limit on the response size, or you can request any block range with a cap of 10K logs in the response. Based on your parameters and the response size limit, this block range should work: [0x1000000, 0x1007fff]"}}"#,
            ),
            // eth.blockrazor.xyz
            (
                200,
                r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"log query range must not exceed 25 blocks"}}"#,
            ),
            // evm.cronos.org
            (
                200,
                r#"{"id":1,"error":{"code":-32000,"message":"maximum [from, to] blocks distance: 2000","data":null},"jsonrpc":"2.0"}"#,
            ),
        ];
        for &(status, body) in REFUSALS {
            let (url, server, _) = answering(status, body).await;
            let err = RpcClient::new(vec![url])
                .unwrap()
                .get_logs(&["0xa0b8".into()], &[], 1_000, 30_000)
                .await
                .unwrap_err();
            server.abort();
            assert!(
                crate::chunker::is_result_too_large(&err) && !escalated_from_rate_limit(&err),
                "{body}: {err:#}"
            );
        }
    }

    /// BNB Chain's own public endpoints refuse getLogs over any range with `-32005 "limit
    /// exceeded"`, three blocks included. That is read as a throttle, never as a range to narrow.
    #[tokio::test]
    async fn bnb_chains_limit_exceeded_is_waited_on_not_narrowed() {
        let (url, server, _) = answering(
            200,
            r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32005,"message":"limit exceeded"}}"#,
        )
        .await;
        let err = RpcClient::new(vec![url])
            .unwrap()
            .get_logs(&["0x55d3".into()], &[], 1_000, 1_002)
            .await
            .unwrap_err();
        server.abort();
        assert!(
            matches!(class_of(&err), Some(FailureClass::RateLimited { .. })),
            "{err:#}"
        );
        assert!(!crate::chunker::is_result_too_large(&err), "{err:#}");
    }
}

/// Each endpoint's batch width is learned from its refusals (GraphOps answers HTTP 413
/// `rpc_batch_too_large` above 100 calls and runs none of them; Alchemy takes ~1000).
#[cfg(test)]
mod batch_width_tests {
    use super::RpcClient;
    use axum::{http::StatusCode, response::IntoResponse, routing::post, Json, Router};
    use serde_json::{json, Value};
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Copy)]
    enum Refusal {
        /// GraphOps: HTTP 413, named code, no call run.
        Http413,
        /// HTTP 413 that states no maximum.
        Http413Bare,
        /// HTTP 200 carrying a top-level JSON-RPC error.
        RpcError,
        /// HTTP 200 with an empty array.
        Empty,
    }

    #[derive(Default)]
    struct Seen {
        /// Sizes of batches the endpoint accepted and ran.
        accepted: Vec<usize>,
        rejected: Vec<usize>,
        /// How many times each call's data was run.
        runs: std::collections::HashMap<String, usize>,
    }

    async fn endpoint(limit: usize, how: Refusal) -> (String, Arc<Mutex<Seen>>) {
        let seen: Arc<Mutex<Seen>> = Arc::default();
        let log = seen.clone();
        let app = Router::new().route(
            "/",
            post(move |Json(req): Json<Value>| {
                let log = log.clone();
                async move {
                    let Value::Array(items) = req else {
                        return Json(json!({"jsonrpc":"2.0","id":1,"result":"0x1"})).into_response();
                    };
                    let mut seen = log.lock().unwrap();
                    if items.len() > limit {
                        seen.rejected.push(items.len());
                        return match how {
                            Refusal::Http413 => (
                                StatusCode::PAYLOAD_TOO_LARGE,
                                r#"{"code":"rpc_batch_too_large","message":"max 100 calls per batch"}"#,
                            )
                                .into_response(),
                            Refusal::Http413Bare => {
                                (StatusCode::PAYLOAD_TOO_LARGE, "too large").into_response()
                            }
                            Refusal::RpcError => Json(json!({"jsonrpc":"2.0","id":null,
                                "error":{"code":-32600,"message":"batch size exceeds the limit"}}))
                            .into_response(),
                            Refusal::Empty => Json(json!([])).into_response(),
                        };
                    }
                    seen.accepted.push(items.len());
                    let answers: Vec<Value> = items
                        .iter()
                        .map(|item| {
                            if item["method"] == "eth_getBlockByNumber" {
                                let b = u64::from_str_radix(
                                    item["params"][0].as_str().unwrap().trim_start_matches("0x"),
                                    16,
                                )
                                .unwrap();
                                *seen.runs.entry(format!("block {b}")).or_default() += 1;
                                json!({"jsonrpc":"2.0","id":item["id"],
                                    "result":{"number":format!("0x{b:x}"),"timestamp":format!("0x{:x}", b * 10)}})
                            } else {
                                let data = item["params"][0]["data"].as_str().unwrap().to_string();
                                *seen.runs.entry(data.clone()).or_default() += 1;
                                json!({"jsonrpc":"2.0","id":item["id"],"result":data})
                            }
                        })
                        .collect();
                    Json(Value::Array(answers)).into_response()
                }
            }),
        );
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
        (format!("http://{addr}/"), seen)
    }

    fn calls(n: usize) -> Vec<(String, String)> {
        (0..n)
            .map(|i| (format!("0x{:040x}", 1), format!("0x{i:08x}")))
            .collect()
    }

    async fn check_calls(
        how: Refusal,
        limit: usize,
        n: usize,
        max_rejections: usize,
        learned: usize,
    ) {
        let (url, seen) = endpoint(limit, how).await;
        let rpc = RpcClient::new(vec![url]).unwrap();
        let calls = calls(n);
        let got = rpc.eth_call_batch_at(&calls, 7).await.expect("answered");
        assert_eq!(got.len(), n);
        for (i, r) in got.iter().enumerate() {
            assert_eq!(
                r.as_deref(),
                Some(calls[i].1.as_str()),
                "call {i} out of place"
            );
        }
        let (accepted, rejected, runs) = {
            let s = seen.lock().unwrap();
            (s.accepted.clone(), s.rejected.clone(), s.runs.clone())
        };
        assert!(accepted.iter().all(|&s| s <= limit), "{accepted:?}");
        assert_eq!(runs.len(), n);
        assert!(runs.values().all(|&c| c == 1), "a call ran twice");
        assert!(rejected.len() <= max_rejections, "{rejected:?}");
        // The refusal was about the batch, not the endpoint: it is still served, and the next batch
        // goes out at the learned width with no further refusal.
        let before = rpc.request_count();
        rpc.eth_call_batch_at(&calls, 8)
            .await
            .expect("served again");
        assert_eq!(
            rpc.request_count() - before,
            n.div_ceil(learned) as u64,
            "the learned width was not kept"
        );
    }

    #[tokio::test]
    async fn a_413_above_100_ends_with_batches_of_at_most_100_and_one_rejection() {
        // The refusal states the maximum, so one rejected attempt is all it costs.
        check_calls(Refusal::Http413, 100, 450, 1, 100).await;
    }

    #[tokio::test]
    async fn a_413_that_states_no_maximum_is_searched_to_the_width_it_takes() {
        // 450 -> 225 -> 112 -> 56 ok -> 84 -> 98 -> 105 -> 101 -> 99 ok -> 100 ok: a binary search between the
        // widest width known good and the narrowest known refused, so it lands on the real limit.
        check_calls(Refusal::Http413Bare, 100, 450, 8, 100).await;
    }

    #[tokio::test]
    async fn an_unstated_limit_of_137_is_found_exactly() {
        check_calls(Refusal::Http413Bare, 137, 1_500, 9, 137).await;
    }

    #[tokio::test]
    async fn a_json_rpc_error_about_the_batch_is_handled_the_same_way() {
        check_calls(Refusal::RpcError, 100, 450, 8, 100).await;
    }

    #[tokio::test]
    async fn a_silent_empty_answer_is_handled_the_same_way() {
        check_calls(Refusal::Empty, 100, 450, 8, 100).await;
    }

    #[tokio::test]
    async fn an_endpoint_that_takes_a_thousand_is_not_narrowed() {
        let (url, seen) = endpoint(1_000, Refusal::Http413).await;
        let rpc = RpcClient::new(vec![url]).unwrap();
        let calls = calls(800);
        for block in 1..=3 {
            rpc.eth_call_batch_at(&calls, block).await.unwrap();
        }
        let seen = seen.lock().unwrap();
        assert_eq!(seen.accepted, vec![800, 800, 800]);
        assert!(seen.rejected.is_empty());
    }

    #[tokio::test]
    async fn header_batches_learn_the_limit_and_answer_every_block_once() {
        let (url, seen) = endpoint(100, Refusal::Http413).await;
        let rpc = RpcClient::new(vec![url]).unwrap();
        let blocks: Vec<u64> = (5_000..6_000).collect();
        let got = rpc.block_timestamps(&blocks).await.expect("answered");
        assert!(blocks.iter().all(|b| got[b] == b * 10));
        let seen = seen.lock().unwrap();
        assert!(
            seen.accepted.iter().all(|&s| s <= 100),
            "{:?}",
            seen.accepted
        );
        assert!(
            seen.runs.values().all(|&c| c == 1),
            "a header was fetched twice"
        );
        assert_eq!(seen.runs.len(), blocks.len());
        // Up to the header fan-out (4) of 200-wide chunks were in flight before the first refusal
        // was learned; none is retried at the same width.
        assert!(seen.rejected.len() <= 4, "{:?}", seen.rejected);
        assert!(seen.rejected.iter().all(|&s| s > 100));
    }
}

/// `--bloom-check`: blocks without logs are checked against their header `logsBloom`.
#[cfg(test)]
mod bloom_check_tests {
    use super::{RpcClient, BLOOM_HEADER_BATCH, BLOOM_HEADER_READS, RETRY_PAUSES};
    use alloy_primitives::{hex, Bloom, BloomInput};
    use axum::{routing::post, Json, Router};
    use serde_json::{json, Value};
    use std::collections::HashSet;
    use std::sync::{Arc, Mutex};

    const ADDR: &str = "0x0000000000000000000000000000000000000001";
    const TOPIC: &str = "0x00000000000000000000000000000000000000000000000000000000000000aa";

    /// One endpoint's scripted `eth_getLogs` answers (each a list of blocks to hold one log; empty
    /// once the script is spent) and the number of getLogs and header calls it took.
    #[derive(Default)]
    struct Endpoint {
        script: Vec<Vec<u64>>,
        get_logs: usize,
        get_logs_ranges: Vec<(String, String)>,
        header_calls: usize,
        header_blocks: Vec<u64>,
        /// Blocks whose header is served without a `logsBloom`.
        bare: HashSet<u64>,
    }

    /// A server whose headers carry a `logsBloom` holding ADDR and TOPIC for `hits`, and nothing for
    /// every other block.
    async fn endpoint(hits: HashSet<u64>, script: Vec<Vec<u64>>) -> (String, Arc<Mutex<Endpoint>>) {
        let state = Arc::new(Mutex::new(Endpoint {
            script,
            ..Default::default()
        }));
        let shared = state.clone();
        let app = Router::new().route(
            "/",
            post(move |Json(req): Json<Value>| {
                let state = shared.clone();
                let hits = hits.clone();
                async move {
                    let header = |b: u64| {
                        let mut bloom = Bloom::default();
                        if hits.contains(&b) {
                            bloom.accrue(BloomInput::Raw(&hex::decode(ADDR).unwrap()));
                            bloom.accrue(BloomInput::Raw(&hex::decode(TOPIC).unwrap()));
                        }
                        let mut h = json!({"number": format!("0x{b:x}"), "hash": format!("0x{b:064x}"),
                            "timestamp": format!("0x{:x}", b * 10),
                            "logsBloom": hex::encode_prefixed(bloom.as_slice())});
                        if state.lock().unwrap().bare.contains(&b) {
                            h.as_object_mut().unwrap().remove("logsBloom");
                        }
                        h
                    };
                    let block_of = |item: &Value| {
                        u64::from_str_radix(
                            item["params"][0].as_str().unwrap().trim_start_matches("0x"),
                            16,
                        )
                        .unwrap()
                    };
                    match &req {
                        Value::Array(items) => {
                            {
                                let mut s = state.lock().unwrap();
                                s.header_calls += 1;
                                s.header_blocks.extend(items.iter().map(block_of));
                            }
                            Json(Value::Array(
                                items
                                    .iter()
                                    .map(|i| json!({"jsonrpc":"2.0","id":i["id"],"result":header(block_of(i))}))
                                    .collect(),
                            ))
                        }
                        item if item["method"] == "eth_getLogs" => {
                            let mut s = state.lock().unwrap();
                            s.get_logs += 1;
                            let f = &item["params"][0];
                            s.get_logs_ranges.push((
                                f["fromBlock"].as_str().unwrap().into(),
                                f["toBlock"].as_str().unwrap().into(),
                            ));
                            let blocks = if s.script.is_empty() {
                                vec![]
                            } else {
                                s.script.remove(0)
                            };
                            let logs: Vec<Value> = blocks
                                .iter()
                                .map(|b| {
                                    json!({"address": ADDR, "topics": [TOPIC], "data": "0x",
                                        "blockNumber": format!("0x{b:x}"),
                                        "transactionHash": format!("0x{b:064x}"),
                                        "logIndex": "0x0"})
                                })
                                .collect();
                            Json(json!({"jsonrpc":"2.0","id":item["id"],"result":logs}))
                        }
                        item if item["method"] == "eth_blockNumber" => {
                            Json(json!({"jsonrpc":"2.0","id":item["id"],"result":"0x6e"}))
                        }
                        item => Json(json!({"jsonrpc":"2.0","id":item["id"],"result":"0x1"})),
                    }
                }
            }),
        );
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(l, app).await;
        });
        (format!("http://{addr}/"), state)
    }

    async fn ask(c: &RpcClient, from: u64, to: u64) -> (Vec<u64>, Vec<std::time::Duration>) {
        RETRY_PAUSES
            .scope(std::cell::RefCell::new(Vec::new()), async {
                let logs = c
                    .get_logs(&[ADDR.into()], &[TOPIC.into()], from, to)
                    .await
                    .unwrap();
                (
                    logs.iter().map(|l| l.block_number).collect(),
                    RETRY_PAUSES.with(|p| p.borrow().clone()),
                )
            })
            .await
    }

    #[tokio::test]
    async fn tip_bloom_check_reads_only_missing_headers_in_the_tip_tail() {
        let (url, state) = endpoint(HashSet::from([110]), vec![vec![], vec![110]]).await;
        let c = RpcClient::new(vec![url])
            .unwrap()
            .with_tip_bloom_check(8, 2);
        assert_eq!(c.block_number().await.unwrap(), 110);

        assert!(ask(&c, 90, 102).await.0.is_empty());
        assert_eq!(state.lock().unwrap().header_calls, 0);

        assert_eq!(ask(&c, 100, 110).await.0, [110]);
        let s = state.lock().unwrap();
        assert_eq!(s.get_logs, 2);
        assert_eq!(s.header_calls, 1);
        assert_eq!(s.header_blocks, (103..110).collect::<Vec<_>>());
    }

    /// The case the check exists for: block 105's bloom holds the address, the first provider
    /// answers `[]`, a second one has the log.
    #[tokio::test]
    async fn an_empty_answer_a_bloom_contradicts_is_asked_again_elsewhere() {
        let hits: HashSet<u64> = [105].into();
        let (liar, liar_state) = endpoint(hits.clone(), vec![]).await;
        let (honest, honest_state) = endpoint(hits, vec![vec![105]]).await;
        // The liar is first in the round-robin, so it takes the first ask.
        let c = RpcClient::new(vec![liar, honest]).unwrap();
        c.set_bloom_check(2);
        let (blocks, pauses) = ask(&c, 100, 110).await;
        assert_eq!(blocks, vec![105], "the log the first answer lacked is kept");
        assert_eq!(liar_state.lock().unwrap().get_logs, 1);
        let honest = honest_state.lock().unwrap();
        assert_eq!(honest.get_logs, 1, "the re-ask went to the other provider");
        assert_eq!(
            honest.get_logs_ranges,
            vec![("0x69".to_string(), "0x69".to_string())],
            "and only over the blocks whose bloom allowed a match"
        );
        assert_eq!(
            pauses.len(),
            1,
            "one backoff before the one re-ask: {pauses:?}"
        );
        let s = c.bloom_stats();
        assert_eq!(
            (s.windows, s.retries, s.recovered, s.accepted),
            (1, 1, 1, 0)
        );
    }

    /// A window in which no header allows a match is empty for certain: no re-ask, no pause.
    #[tokio::test]
    async fn an_empty_answer_every_bloom_agrees_with_is_not_asked_again() {
        let (url, state) = endpoint(HashSet::new(), vec![]).await;
        let c = RpcClient::new(vec![url]).unwrap();
        c.set_bloom_check(3);
        let (blocks, pauses) = ask(&c, 100, 110).await;
        assert!(blocks.is_empty());
        assert!(pauses.is_empty(), "{pauses:?}");
        assert_eq!(state.lock().unwrap().get_logs, 1);
        let s = c.bloom_stats();
        assert_eq!((s.windows, s.negative, s.retries, s.accepted), (1, 1, 0, 0));
    }

    /// A false positive: the bloom allows a match that is not there. After the bounded re-asks the
    /// empty answer stands, and is counted.
    #[tokio::test]
    async fn a_persistent_false_positive_is_accepted_after_the_retries_and_counted() {
        let (url, state) = endpoint([103].into(), vec![]).await;
        let c = RpcClient::new(vec![url]).unwrap();
        c.set_bloom_check(3);
        let (blocks, pauses) = ask(&c, 100, 110).await;
        assert!(blocks.is_empty());
        assert_eq!(
            state.lock().unwrap().get_logs,
            1 + 3,
            "the ask and three re-asks"
        );
        assert_eq!(pauses.len(), 3);
        assert!(
            pauses.windows(2).all(|w| w[1] > w[0]),
            "backing off: {pauses:?}"
        );
        let s = c.bloom_stats();
        assert_eq!((s.retries, s.recovered, s.accepted), (3, 0, 1));
    }

    /// A window wider than the header batch (800) is read in several batches, and a match in the first
    /// and the last batch still bounds the re-ask over both.
    #[tokio::test]
    async fn a_window_wider_than_the_header_batch_is_checked_batch_by_batch() {
        let (url, state) = endpoint([5, 2500].into(), vec![]).await;
        let c = RpcClient::new(vec![url]).unwrap();
        c.set_bloom_check(1);
        let (blocks, _) = ask(&c, 0, 2599).await;
        assert!(blocks.is_empty());
        let s = c.bloom_stats();
        assert_eq!(
            (s.windows, s.unchecked, s.negative, s.accepted),
            (1, 0, 0, 1)
        );
        let st = state.lock().unwrap();
        assert!(st.header_calls >= 4, "{} header calls", st.header_calls);
        assert_eq!(
            st.get_logs_ranges.last().unwrap(),
            &("0x5".to_string(), "0x9c4".to_string()),
            "re-asked over the first to the last allowed block"
        );
    }

    /// The header read is capped at BLOOM_HEADER_BATCH blocks per call, not left to the transport's
    /// own chunking: a 2600-block empty window takes four reads of 800, 800, 800 and 200 blocks.
    #[tokio::test]
    async fn a_wide_window_reads_its_headers_in_capped_batches() {
        let (url, _) = endpoint(HashSet::new(), vec![]).await;
        let c = RpcClient::new(vec![url]).unwrap();
        c.set_bloom_check(1);
        let reads = BLOOM_HEADER_READS
            .scope(std::cell::RefCell::new(Vec::new()), async {
                let (blocks, _) = ask(&c, 0, 2599).await;
                assert!(blocks.is_empty());
                BLOOM_HEADER_READS.with(|r| r.borrow().clone())
            })
            .await;
        assert_eq!(reads, vec![800, 800, 800, 200]);
        assert!(reads.iter().all(|&n| n as u64 <= BLOOM_HEADER_BATCH));
        assert_eq!(c.bloom_stats().negative, 1);
    }

    /// A header without a `logsBloom` says nothing either way: the window is accepted unchecked,
    /// not counted as verified empty.
    #[tokio::test]
    async fn a_header_without_a_logs_bloom_leaves_the_window_unchecked() {
        let (url, state) = endpoint(HashSet::new(), vec![]).await;
        state.lock().unwrap().bare.insert(105);
        let c = RpcClient::new(vec![url]).unwrap();
        c.set_bloom_check(2);
        let (blocks, pauses) = ask(&c, 100, 110).await;
        assert!(blocks.is_empty());
        assert!(pauses.is_empty(), "{pauses:?}");
        assert_eq!(state.lock().unwrap().get_logs, 1, "no re-ask");
        let s = c.bloom_stats();
        assert_eq!(
            (s.windows, s.unchecked, s.negative, s.retries, s.accepted),
            (1, 1, 0, 0, 0)
        );
    }

    /// The bloom-check log lines read as plain sentences: no run of spaces left by a joined string.
    #[test]
    fn the_bloom_log_lines_have_single_spaces() {
        let lines = [
            nuthatch_core::rpc::bloom_recovered_message(100, 110, "http://host", 1),
            nuthatch_core::rpc::bloom_accepted_message(100, 110, 2, 1, 1),
        ];
        for l in &lines {
            assert!(
                l.starts_with("bloom check: eth_getLogs for 100..=110 "),
                "{l}"
            );
            assert!(!l.contains("  "), "double space in {l:?}");
        }
    }

    /// Off (the default) costs nothing: no header call and no second getLogs.
    #[tokio::test]
    async fn without_the_flag_an_empty_answer_is_taken_as_it_comes() {
        let (url, state) = endpoint([105].into(), vec![vec![]]).await;
        let c = RpcClient::new(vec![url]).unwrap();
        let (blocks, _) = ask(&c, 100, 110).await;
        assert!(blocks.is_empty());
        let s = state.lock().unwrap();
        assert_eq!((s.get_logs, s.header_calls), (1, 0));
        assert_eq!(c.bloom_stats(), Default::default());
    }

    /// The tip race a user hit: a lagging provider answers [100, 101] with block 100's log and
    /// silently leaves out block 101, whose bloom holds the address. The answer is not empty, yet the
    /// missing block is asked again on the other provider, over that block alone, and merged.
    #[tokio::test]
    async fn a_partially_omitted_window_recovers_from_another_endpoint() {
        let hits = HashSet::from([100, 101]);
        let (first, first_state) = endpoint(hits.clone(), vec![vec![100]]).await;
        let (second, second_state) = endpoint(hits, vec![vec![101]]).await;
        let c = RpcClient::new(vec![first, second]).unwrap();
        c.set_bloom_check(2);
        let (blocks, pauses) = ask(&c, 100, 101).await;
        assert_eq!(
            blocks,
            vec![100, 101],
            "block 101 recovered, block 100 not doubled"
        );
        assert_eq!(blocks.len(), 2);
        assert_eq!(
            pauses.len(),
            1,
            "one backoff before the one re-ask: {pauses:?}"
        );
        assert_eq!(first_state.lock().unwrap().get_logs, 1);
        let second = second_state.lock().unwrap();
        assert_eq!(second.get_logs, 1, "the re-ask went to the other provider");
        assert_eq!(
            second.get_logs_ranges,
            vec![("0x65".into(), "0x65".into())],
            "and only over the block the answer left out"
        );
        let s = c.bloom_stats();
        assert_eq!(
            (s.windows, s.retries, s.recovered, s.accepted),
            (1, 1, 1, 0)
        );
    }

    /// A block missing from a non-empty answer whose bloom rules the nest out is empty for certain:
    /// one header read for that block alone, no re-ask, no pause.
    #[tokio::test]
    async fn a_negative_bloom_on_the_trailing_block_needs_no_retry() {
        let (url, state) = endpoint([100].into(), vec![vec![100]]).await;
        let c = RpcClient::new(vec![url]).unwrap();
        c.set_bloom_check(2);
        let (blocks, pauses) = ask(&c, 100, 101).await;
        assert_eq!(blocks, vec![100]);
        assert!(pauses.is_empty());
        let state = state.lock().unwrap();
        assert_eq!(state.get_logs, 1);
        assert_eq!(state.header_blocks, vec![101]);
        let s = c.bloom_stats();
        assert_eq!((s.windows, s.negative, s.retries), (1, 1, 0));
    }

    /// The bloom of the left-out block allows a match but no provider ever has a log there: after
    /// the re-asks the answer stands as it came (a bloom false positive), counted, never an error.
    #[tokio::test]
    async fn a_partial_answer_the_retries_never_mend_is_accepted_as_it_came() {
        let hits = HashSet::from([100, 101]);
        let (first, first_state) = endpoint(hits.clone(), vec![vec![100]]).await;
        let (second, second_state) = endpoint(hits, vec![]).await;
        let c = RpcClient::new(vec![first, second]).unwrap();
        c.set_bloom_check(2);
        let (blocks, pauses) = ask(&c, 100, 101).await;
        assert_eq!(blocks, vec![100]);
        assert_eq!(pauses.len(), 2, "{pauses:?}");
        let asks = first_state.lock().unwrap().get_logs + second_state.lock().unwrap().get_logs;
        assert_eq!(asks, 1 + 2, "the ask and two re-asks");
        let s = c.bloom_stats();
        assert_eq!(
            (s.windows, s.retries, s.recovered, s.accepted, s.negative),
            (1, 2, 0, 1, 0)
        );
    }

    /// A re-ask that mends one left-out block but still lacks another does not end the check: the
    /// next re-ask spans the block still without a log, and both are merged.
    #[tokio::test]
    async fn a_partly_mended_window_keeps_asking_for_the_blocks_still_missing() {
        let (url, state) = endpoint(
            [100, 101, 102].into(),
            vec![vec![100], vec![101], vec![102]],
        )
        .await;
        let c = RpcClient::new(vec![url]).unwrap();
        c.set_bloom_check(3);
        let (blocks, pauses) = ask(&c, 100, 102).await;
        assert_eq!(blocks, vec![100, 101, 102]);
        assert_eq!(pauses.len(), 2, "{pauses:?}");
        assert_eq!(
            state.lock().unwrap().get_logs_ranges[1..],
            [
                ("0x65".to_string(), "0x66".to_string()),
                ("0x66".to_string(), "0x66".to_string())
            ],
            "the second re-ask spans only the block still missing"
        );
        let s = c.bloom_stats();
        assert_eq!(
            (s.windows, s.retries, s.recovered, s.accepted),
            (1, 2, 1, 0)
        );
    }

    /// A partly mended window whose last left-out block never turns up keeps what was mended, uses
    /// the re-asks left, and counts as recovered, not accepted.
    #[tokio::test]
    async fn a_partly_mended_window_keeps_what_it_mended_when_the_retries_run_out() {
        let (url, _) = endpoint([100, 101, 102].into(), vec![vec![100], vec![101]]).await;
        let c = RpcClient::new(vec![url]).unwrap();
        c.set_bloom_check(2);
        let (blocks, pauses) = ask(&c, 100, 102).await;
        assert_eq!(blocks, vec![100, 101]);
        assert_eq!(pauses.len(), 2, "{pauses:?}");
        let s = c.bloom_stats();
        assert_eq!((s.retries, s.recovered, s.accepted), (2, 1, 0));
    }

    /// A re-ask whose only logs are in blocks the answer already held mends nothing: the re-asks go
    /// on until they run out, and the window is accepted.
    #[tokio::test]
    async fn retries_with_only_already_covered_blocks_keep_the_original_answer() {
        let (url, state) = endpoint(
            [100, 101, 102, 103].into(),
            vec![vec![100, 102], vec![102], vec![102]],
        )
        .await;
        let c = RpcClient::new(vec![url]).unwrap();
        c.set_bloom_check(2);
        let (blocks, pauses) = ask(&c, 100, 103).await;
        assert_eq!(blocks, vec![100, 102]);
        assert_eq!(pauses.len(), 2);
        assert_eq!(state.lock().unwrap().get_logs, 3);
        let s = c.bloom_stats();
        assert_eq!((s.retries, s.recovered, s.accepted), (2, 0, 1));
    }

    /// The re-ask span runs over a block the answer already held: its log is not doubled, and the
    /// merged answer is in block order.
    #[tokio::test]
    async fn recovered_logs_are_sorted_and_overlap_is_deduplicated() {
        let (url, _) = endpoint(
            [100, 101, 102, 103].into(),
            vec![vec![100, 102], vec![103, 102, 101]],
        )
        .await;
        let c = RpcClient::new(vec![url]).unwrap();
        c.set_bloom_check(2);
        let (blocks, _) = ask(&c, 100, 103).await;
        assert_eq!(blocks, vec![100, 101, 102, 103]);
        assert_eq!(c.bloom_stats().recovered, 1);
    }

    /// A 2600-block answer with logs in two blocks reads the headers of the other 2598, still at
    /// most BLOOM_HEADER_BATCH blocks per call.
    #[tokio::test]
    async fn a_wide_partial_window_reads_only_missing_headers_in_capped_batches() {
        let (url, state) = endpoint([100, 900].into(), vec![vec![100, 900]]).await;
        let c = RpcClient::new(vec![url]).unwrap();
        c.set_bloom_check(1);
        let reads = BLOOM_HEADER_READS
            .scope(std::cell::RefCell::new(Vec::new()), async {
                let (blocks, _) = ask(&c, 0, 2599).await;
                assert_eq!(blocks, vec![100, 900]);
                BLOOM_HEADER_READS.with(|r| r.borrow().clone())
            })
            .await;
        assert_eq!(reads, vec![800, 800, 800, 198]);
        assert!(reads.iter().all(|&n| n as u64 <= BLOOM_HEADER_BATCH));
        let expected: Vec<_> = (0..2600).filter(|b| ![100, 900].contains(b)).collect();
        let mut read = state.lock().unwrap().header_blocks.clone();
        read.sort_unstable();
        assert_eq!(read, expected);
        assert_eq!(c.bloom_stats().negative, 1);
    }

    /// A left-out block whose header has no `logsBloom` says nothing: the answer's logs come back
    /// unchanged, counted unchecked, not verified.
    #[tokio::test]
    async fn an_unreadable_bloom_keeps_a_partial_answer_unchecked() {
        let (url, state) = endpoint([100, 101].into(), vec![vec![100]]).await;
        state.lock().unwrap().bare.insert(101);
        let c = RpcClient::new(vec![url]).unwrap();
        c.set_bloom_check(2);
        let (blocks, pauses) = ask(&c, 100, 101).await;
        assert_eq!(blocks, vec![100]);
        assert!(pauses.is_empty());
        assert_eq!(state.lock().unwrap().get_logs, 1);
        let s = c.bloom_stats();
        assert_eq!(
            (s.windows, s.unchecked, s.negative, s.retries),
            (1, 1, 0, 0)
        );
    }

    /// An answer with a log in every block of the window leaves nothing to check: no header call.
    #[tokio::test]
    async fn an_answer_covering_every_block_costs_no_header_calls() {
        let (url, state) = endpoint([100, 101].into(), vec![vec![100, 101]]).await;
        let c = RpcClient::new(vec![url]).unwrap();
        c.set_bloom_check(2);
        let (blocks, _) = ask(&c, 100, 101).await;
        assert_eq!(blocks, vec![100, 101]);
        let s = state.lock().unwrap();
        assert_eq!((s.get_logs, s.header_calls), (1, 0));
        assert_eq!(c.bloom_stats(), Default::default());
    }

    /// Off (the default), a partial answer is taken as it comes: one getLogs, no header call.
    #[tokio::test]
    async fn without_the_flag_a_partial_answer_costs_no_header_calls() {
        let (url, state) = endpoint([100, 101].into(), vec![vec![100]]).await;
        let c = RpcClient::new(vec![url]).unwrap();
        let (blocks, _) = ask(&c, 100, 101).await;
        assert_eq!(blocks, vec![100]);
        let s = state.lock().unwrap();
        assert_eq!((s.get_logs, s.header_calls), (1, 0));
        assert_eq!(c.bloom_stats(), Default::default());
    }

    /// The measurement behind the PR numbers, against a real chain. Reads the endpoint from
    /// `NUTHATCH_LIVE_RPC` (never printed) and the rest from `LIVE_*`; run by hand:
    /// `NUTHATCH_LIVE_RPC=... LIVE_ADDRS=0x..,0x.. LIVE_TOPIC=0x.. LIVE_BLOCKS=1000 LIVE_WINDOW=50
    /// cargo test -p nuthatch --lib live_bloom_overhead -- --ignored --nocapture`
    #[tokio::test]
    #[ignore = "needs a live RPC endpoint"]
    async fn live_bloom_overhead() {
        let url = std::env::var("NUTHATCH_LIVE_RPC").expect("NUTHATCH_LIVE_RPC");
        let var = |k: &str, d: &str| std::env::var(k).unwrap_or(d.to_string());
        let addrs: Vec<String> = var("LIVE_ADDRS", "")
            .split(',')
            .filter(|s| !s.is_empty())
            .map(Into::into)
            .collect();
        let topics: Vec<String> = var("LIVE_TOPIC", "")
            .split(',')
            .filter(|s| !s.is_empty())
            .map(Into::into)
            .collect();
        let blocks: u64 = var("LIVE_BLOCKS", "1000").parse().unwrap();
        let window: u64 = var("LIVE_WINDOW", "50").parse().unwrap();
        let retries: usize = var("LIVE_RETRIES", "2").parse().unwrap();
        let probe = RpcClient::new(vec![url.clone()]).unwrap();
        let from: u64 = match std::env::var("LIVE_FROM") {
            Ok(f) => f.parse().unwrap(),
            Err(_) => probe.block_number().await.unwrap() - 50_000,
        };
        for check in [0, retries, 0, retries] {
            let c = RpcClient::new(vec![url.clone()]).unwrap();
            c.set_bloom_check(check);
            let t0 = std::time::Instant::now();
            let (mut logs, mut empty_windows) = (0usize, 0usize);
            let mut b = from;
            while b < from + blocks {
                let to = (b + window - 1).min(from + blocks - 1);
                let got = c.get_logs(&addrs, &topics, b, to).await.unwrap();
                empty_windows += got.is_empty() as usize;
                logs += got.len();
                b = to + 1;
            }
            println!(
                "bloom_check={check} blocks={blocks} window={window} from={from} logs={logs} \
                 empty_windows={empty_windows} requests={} wall={:?} {:?}",
                c.request_count(),
                t0.elapsed(),
                c.bloom_stats()
            );
        }
    }
}

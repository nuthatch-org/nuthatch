//! `POST /rpc` (#3277): an Ethereum JSON-RPC endpoint a wallet app can add as its node. Opt-in with
//! `NUTHATCH_NODE_RPC`; without it the route does not exist.
//!
//! `eth_getLogs` is answered from the nest when the nest can prove the answer is complete, and every
//! other request goes to the operator's upstream RPC unchanged. **Anything in doubt is forwarded**:
//! a partial or empty local answer would be read as "there is nothing there".

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde_json::{json, Value};

use crate::registry::{DecodeRegistry, EventDecoder};
use crate::serve::AppState;

/// `1` serves loopback peers only; `all` serves any peer that can reach the port.
pub const ENV: &str = "NUTHATCH_NODE_RPC";
const MAX_BATCH: usize = 100;
/// The largest upstream answer relayed, so a huge one cannot exceed the cursor's memory budget.
const MAX_UPSTREAM_BYTES: usize = 32 << 20;

/// What the route needs beyond [`AppState`], built once per nest.
pub struct Node {
    upstream: Vec<String>,
    http: reqwest::Client,
    registry: Arc<DecodeRegistry>,
    /// Each configured contract's address, lowercased, with its `start_block`.
    contracts: Vec<(String, u64)>,
    any_peer: bool,
    local: AtomicU64,
    forwarded: AtomicU64,
}

impl Node {
    /// `None` unless [`ENV`] asks for the route and there is an upstream to forward to.
    pub fn from_env(config: &crate::config::Config, registry: Arc<DecodeRegistry>) -> Option<Node> {
        let any_peer = match std::env::var(ENV).ok()?.as_str() {
            "1" => false,
            "all" => true,
            "" | "0" => return None,
            other => {
                tracing::warn!("{ENV}={other}: want 1 or all; /rpc stays off");
                return None;
            }
        };
        let upstream = if config.node_rpc_urls.is_empty() {
            crate::rpc::select_rpcs(&[], config.nest.rpc_urls.clone())
        } else {
            config.node_rpc_urls.clone()
        };
        if upstream.is_empty() {
            tracing::warn!("{ENV} is set but this nest has no RPC to forward to; /rpc stays off");
            return None;
        }
        let contracts = config
            .contracts
            .iter()
            .map(|c| (c.address.to_lowercase(), c.start_block.unwrap_or(0)))
            .collect();
        Self::new(upstream, registry, contracts, any_peer)
    }

    pub fn new(
        upstream: Vec<String>,
        registry: Arc<DecodeRegistry>,
        contracts: Vec<(String, u64)>,
        any_peer: bool,
    ) -> Option<Node> {
        let http = reqwest::Client::builder()
            .user_agent("nuthatch")
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(30))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .ok()?;
        Some(Node {
            upstream,
            http,
            registry,
            contracts,
            any_peer,
            local: AtomicU64::new(0),
            forwarded: AtomicU64::new(0),
        })
    }

    /// The `/metrics` lines, present only while the route is on.
    pub fn metrics(&self) -> String {
        format!(
            "# HELP nuthatch_node_rpc_requests_total JSON-RPC requests on /rpc, by who answered.\n\
             # TYPE nuthatch_node_rpc_requests_total counter\n\
             nuthatch_node_rpc_requests_total{{route=\"local\"}} {}\n\
             nuthatch_node_rpc_requests_total{{route=\"forwarded\"}} {}\n",
            self.local.load(Relaxed),
            self.forwarded.load(Relaxed)
        )
    }

    /// Count and log one request. `range` is the filter's own block bounds, for `eth_getLogs`.
    fn note(&self, request: &Value, local: bool) {
        let (counter, route) = if local {
            (&self.local, "local")
        } else {
            (&self.forwarded, "forwarded")
        };
        counter.fetch_add(1, Relaxed);
        let method: String = request["method"]
            .as_str()
            .unwrap_or("?")
            .chars()
            .take(64)
            .collect();
        let range = (method == "eth_getLogs").then(|| {
            let bound = |k: &str| {
                let v = request["params"][0][k].to_string();
                v.chars().take(20).collect::<String>()
            };
            format!("{}..{}", bound("fromBlock"), bound("toBlock"))
        });
        tracing::info!(
            method = %method.escape_default(),
            range = range.as_deref().unwrap_or("-"),
            "node rpc: {route}"
        );
    }

    /// Send `body` to the first upstream that answers it. Errors never name a URL: it may hold a key.
    async fn forward(&self, body: Bytes) -> Result<(StatusCode, Vec<u8>), &'static str> {
        let mut last = "upstream unreachable";
        for url in &self.upstream {
            let sent = self
                .http
                .post(url)
                .header(header::CONTENT_TYPE, "application/json")
                .body(body.clone())
                .send()
                .await;
            let mut answer = match sent {
                Ok(a) => a,
                Err(_) => continue,
            };
            let status = answer.status();
            if status.as_u16() == 429 || status.is_server_error() {
                last = "upstream refused the request";
                continue;
            }
            let mut out = Vec::new();
            loop {
                match answer.chunk().await {
                    Ok(Some(c)) if out.len() + c.len() <= MAX_UPSTREAM_BYTES => {
                        out.extend_from_slice(&c)
                    }
                    Ok(Some(_)) => return Err("upstream answer is too large to relay"),
                    Ok(None) => return Ok((status, out)),
                    Err(_) => return Err("upstream connection failed mid-answer"),
                }
            }
        }
        Err(last)
    }

    /// One request of a batch, forwarded on its own. `None` for a notification with no answer.
    async fn forward_one(&self, request: &Value) -> Option<Value> {
        let answer = match self.forward(request.to_string().into()).await {
            Ok((_, body)) => {
                serde_json::from_slice(&body).map_err(|_| "upstream answer is not JSON")
            }
            Err(e) => Err(e),
        };
        match (answer, request.get("id")) {
            (_, None) => None,
            (Ok(v), _) => Some(v),
            (Err(e), Some(id)) => Some(failure(id.clone(), -32603, e)),
        }
    }

    /// The answer to `request` from the nest, or `None` to forward it.
    async fn local(&self, s: &AppState, request: &Value) -> Option<Value> {
        if request["method"] != "eth_getLogs" {
            return None;
        }
        let id = request.get("id")?;
        let filter = Filter::parse(request.get("params")?)?;
        let logs = self.logs(s, &filter).await?;
        Some(json!({ "jsonrpc": "2.0", "id": id, "result": logs }))
    }

    async fn logs(&self, s: &AppState, filter: &Filter) -> Option<Vec<Value>> {
        // Every (address, topic0) pair must be a stored event: an address may emit any listed topic.
        let tables = self.registry.tables();
        let mut wanted: Vec<&EventDecoder> = Vec::new();
        let mut floor = 0;
        for address in &filter.addresses {
            let starts = self.contracts.iter().filter(|(a, _)| a == address);
            floor = floor.max(starts.map(|(_, start)| *start).min()?);
            for topic0 in filter.topics.first()? {
                let before = wanted.len();
                wanted.extend(tables.iter().copied().filter(|d| {
                    format!("{:#x}", d.contract) == *address
                        && format!("{:#x}", d.topic0) == *topic0
                }));
                if wanted.len() == before || !wanted[before..].iter().all(|d| d.reencodable()) {
                    return None;
                }
            }
        }
        let meta = |key: &str| s.store.get_meta(key).ok().flatten();
        let block = |key: &str| meta(key).and_then(|v| v.parse::<u64>().ok());
        // A log that matched a declared event and did not decode was never stored.
        if meta(crate::store::UNDECODED_KEY).is_some() {
            return None;
        }
        floor = floor.max(block("start_block")?);
        if filter.from < floor || filter.to > block("last_block")? {
            return None;
        }
        let generation = s.store.rows_generation();
        let queries = wanted
            .iter()
            .map(|d| {
                format!(
                    "SELECT * FROM \"{}\" WHERE block_number BETWEEN {} AND {}",
                    d.table.replace('"', "\"\""),
                    filter.from,
                    filter.to
                )
            })
            .collect();
        let answers = crate::serve::complete_rows(s, queries).await?;
        let indexes = s.store.tx_indexes_in(filter.from, filter.to).ok()?;
        // A commit or rollback during the read could leave it short of blocks.
        if s.store.rows_generation() != generation || filter.to > block("last_block")? {
            return None;
        }
        let mut logs = std::collections::BTreeMap::new();
        for (decoder, rows) in wanted.iter().zip(answers) {
            for row in rows {
                let number = |k: &str| match &row[k] {
                    Value::Number(n) => n.as_u64(),
                    v => v.as_str()?.parse::<u64>().ok(),
                };
                let (at, index) = (number("block_number")?, number("log_index")?);
                let (topics, data) = decoder.raw_log(&row)?;
                let topics: Vec<String> = topics.iter().map(|t| format!("{t:#x}")).collect();
                if !filter.matches(&topics) {
                    continue;
                }
                let mut log = json!({
                    "address": format!("{:#x}", decoder.contract),
                    "topics": topics,
                    "data": format!("0x{}", hex::encode(data)),
                    "blockNumber": format!("{at:#x}"),
                    "blockHash": row["block_hash"].as_str()?,
                    "transactionHash": row["tx_hash"].as_str()?,
                    "logIndex": format!("{index:#x}"),
                    "removed": false,
                });
                // Omitted where no source gave it: never invented.
                if let Some(tx) = indexes.get(&(at, index)) {
                    log["transactionIndex"] = json!(format!("{tx:#x}"));
                }
                logs.insert((at, index), log);
            }
        }
        Some(logs.into_values().collect())
    }
}

/// An `eth_getLogs` filter the nest can reason about.
#[derive(Debug, PartialEq)]
struct Filter {
    addresses: BTreeSet<String>,
    /// Per position, the accepted values; empty is a wildcard.
    topics: Vec<Vec<String>>,
    from: u64,
    to: u64,
}

impl Filter {
    /// `None` for anything but explicit addresses, a topic0 and two numbered bounds: a tag like
    /// `latest` means the chain's head, which only the upstream knows.
    fn parse(params: &Value) -> Option<Filter> {
        let [filter] = params.as_array()?.as_slice() else {
            return None;
        };
        let filter = filter.as_object()?;
        let known = ["address", "topics", "fromBlock", "toBlock"];
        if !filter.keys().all(|k| known.contains(&k.as_str())) {
            return None;
        }
        let one_or_many = |v: &Value, digits: usize| -> Option<Vec<String>> {
            let list = match v {
                Value::Null => return Some(Vec::new()),
                Value::Array(list) => list.iter().collect(),
                one => vec![one],
            };
            list.into_iter()
                .map(|v| {
                    let v = v.as_str()?.to_ascii_lowercase();
                    let hex = v.strip_prefix("0x")?;
                    (hex.len() == digits && hex.bytes().all(|b| b.is_ascii_hexdigit())).then_some(v)
                })
                .collect()
        };
        let block = |k: &str| -> Option<u64> {
            match filter.get(k)?.as_str()? {
                "earliest" => Some(0),
                v => u64::from_str_radix(v.strip_prefix("0x")?, 16).ok(),
            }
        };
        let addresses: BTreeSet<String> = one_or_many(filter.get("address")?, 40)?
            .into_iter()
            .collect();
        let topics: Vec<Vec<String>> = filter
            .get("topics")?
            .as_array()?
            .iter()
            .map(|t| one_or_many(t, 64))
            .collect::<Option<_>>()?;
        let (from, to) = (block("fromBlock")?, block("toBlock")?);
        let answerable = !addresses.is_empty()
            && topics.len() <= 4
            && topics.first().is_some_and(|t| !t.is_empty())
            && from <= to;
        answerable.then_some(Filter {
            addresses,
            topics,
            from,
            to,
        })
    }

    fn matches(&self, topics: &[String]) -> bool {
        self.topics
            .iter()
            .enumerate()
            .all(|(i, want)| want.is_empty() || topics.get(i).is_some_and(|t| want.contains(t)))
    }
}

fn failure(id: Value, code: i64, message: &str) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } })
}

fn reply(status: StatusCode, body: Vec<u8>) -> Response {
    (status, [(header::CONTENT_TYPE, "application/json")], body).into_response()
}

fn refuse(status: StatusCode, message: &str) -> Response {
    let body = failure(Value::Null, -32600, message);
    reply(status, body.to_string().into_bytes())
}

/// A web page on another site must not spend the operator's RPC key through their own browser.
fn foreign_page(headers: &HeaderMap) -> bool {
    let Some(origin) = headers.get(header::ORIGIN) else {
        return false;
    };
    let Ok(origin) = origin.to_str() else {
        return true;
    };
    let Ok(url) = reqwest::Url::parse(origin) else {
        return true;
    };
    matches!(url.scheme(), "http" | "https")
        && !matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"))
}

pub(crate) async fn handle(
    State(s): State<AppState>,
    peer: Option<axum::Extension<crate::serve::Peer>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let Some(node) = s.node.clone() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    // A proxy on this host connects from loopback on behalf of anyone.
    let proxied = ["forwarded", "x-forwarded-for"]
        .iter()
        .any(|h| headers.contains_key(*h));
    let loopback = peer.is_some_and(|p| p.0 .0.ip().to_canonical().is_loopback());
    if !node.any_peer && (proxied || !loopback) {
        return refuse(
            StatusCode::FORBIDDEN,
            "/rpc serves loopback peers only; NUTHATCH_NODE_RPC=all opens it",
        );
    }
    if foreign_page(&headers) {
        return refuse(StatusCode::FORBIDDEN, "/rpc does not serve web pages");
    }
    // A mount restricted to named queries does not hand out its rows by another door (RFC-0034).
    if !s.surface.free_form_allowed() {
        return refuse(StatusCode::FORBIDDEN, "this mount does not serve /rpc");
    }
    let Ok(parsed) = serde_json::from_slice::<Value>(&body) else {
        let body = failure(Value::Null, -32700, "parse error");
        return reply(StatusCode::OK, body.to_string().into_bytes());
    };
    let Some(batch) = parsed.as_array() else {
        let local = node.local(&s, &parsed).await;
        node.note(&parsed, local.is_some());
        return match local {
            Some(answer) => reply(StatusCode::OK, answer.to_string().into_bytes()),
            None => relay(&node, body, parsed.get("id")).await,
        };
    };
    if batch.len() > MAX_BATCH {
        return refuse(StatusCode::OK, "batch is larger than 100 requests");
    }
    let mut local = Vec::with_capacity(batch.len());
    for request in batch {
        let answer = node.local(&s, request).await;
        node.note(request, answer.is_some());
        local.push(answer);
    }
    // Nothing held here: the upstream gets the batch exactly as it was sent.
    if local.iter().all(Option::is_none) {
        return relay(&node, body, Some(&Value::Null)).await;
    }
    let mut answers = Vec::with_capacity(batch.len());
    let mut bytes = 0;
    for (request, local) in batch.iter().zip(local) {
        let answer = match local {
            Some(a) => Some(a),
            None => node.forward_one(request).await,
        };
        if let Some(a) = answer {
            let text = a.to_string();
            bytes += text.len();
            if bytes > MAX_UPSTREAM_BYTES {
                return refuse(StatusCode::OK, "batch answer is too large");
            }
            answers.push(text);
        }
    }
    reply(
        StatusCode::OK,
        format!("[{}]", answers.join(",")).into_bytes(),
    )
}

async fn relay(node: &Node, body: Bytes, id: Option<&Value>) -> Response {
    match node.forward(body).await {
        Ok((status, answer)) => reply(status, answer),
        Err(e) => {
            let body = failure(id.cloned().unwrap_or(Value::Null), -32603, e);
            reply(StatusCode::OK, body.to_string().into_bytes())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_bounded_explicit_filter_is_answerable() {
        let address = format!("0x{}", "11".repeat(20));
        let topic = format!("0x{}", "22".repeat(32));
        let ok =
            json!({ "address": address, "topics": [topic], "fromBlock": "0x1", "toBlock": "0x2" });
        assert!(Filter::parse(&json!([ok])).is_some());
        for (key, value) in [
            ("toBlock", json!("latest")),
            ("fromBlock", json!("0x3")),
            ("address", json!([])),
            ("topics", json!([])),
            ("topics", json!([null, topic])),
            ("blockHash", json!(topic)),
        ] {
            let mut bad = ok.clone();
            bad[key] = value;
            assert_eq!(Filter::parse(&json!([bad])), None, "{key}");
        }
    }

    #[test]
    fn later_topic_positions_narrow_the_answer() {
        let filter = Filter {
            addresses: BTreeSet::new(),
            topics: vec![vec!["a".into()], vec![], vec!["c".into()]],
            from: 0,
            to: 0,
        };
        let topics = |t: &[&str]| t.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert!(filter.matches(&topics(&["a", "x", "c"])));
        assert!(!filter.matches(&topics(&["a", "x", "d"])));
        assert!(!filter.matches(&topics(&["a", "x"])));
    }
}

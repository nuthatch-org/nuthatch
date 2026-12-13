//! An opt-in JSON-RPC route (`POST /rpc`, `--json-rpc`) so a wallet app can use a nest as its node.
//!
//! A nest holds no EVM state, so almost everything is **forwarded** to the operator's upstream node,
//! unchanged, and the upstream's answer (an error included) is passed back as it came. The one method
//! the nest's own rows can answer is `eth_getLogs`, and only when it can answer it *exactly*:
//!
//! * the filter names an address, and every address in it is one the nest declares;
//! * topic0 is present, and every alternative listed is an event the nest stores for every one of
//!   those addresses;
//! * both bounds are block numbers, and the whole range lies inside sealed history this nest read
//!   from the start (the nest's recorded start block, or the contract's if later) through
//!   `sealed_through`, with no log of a declared event having failed to decode since start;
//! * every row in the range carries its `transactionIndex`, and every row's topics and data can be
//!   rebuilt from its typed parameters and decode back to the very values stored.
//!
//! Anything else forwards the **whole** request. A partial answer, or an empty one standing in for
//! "not held", is never given. The rebuilt topics and data are an inference for canonically encoded
//! events (raw topics and data are not stored); see [`nuthatch_decode::registry::EventDecoder::encode_log`].

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use alloy_primitives::{Address, B256};
use axum::{
    body::Bytes,
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde_json::{json, Map, Value};

use crate::registry::{DecodeRegistry, DecodedRow, EventDecoder, TableSchema};

/// The most logs one local answer may hold. A filter that matches more is forwarded whole: an
/// upstream applies its own limit, and the nest does not invent one.
const MAX_LOCAL_LOGS: usize = 10_000;

/// The widest batch the route takes.
const MAX_BATCH: usize = 1_000;

/// How long the upstream may take to answer one call.
const UPSTREAM_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

/// What the nest has proven it holds, read from its store for one request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Coverage {
    /// The block the nest's range began at (`start_block` in its store), if recorded.
    pub start: Option<u64>,
    /// The sealed watermark: blocks up to and including it are in sealed segments.
    pub sealed_through: u64,
    /// Whether any declared event's log has failed to decode since start. Such a log is a row the
    /// nest does not hold, so no range can be called complete once one has been seen.
    pub undecoded: bool,
    /// Whether the persisted decode-failure marker covers a block of the filter's range (or could not
    /// be read). Survives a restart, which the in-memory count above does not.
    pub range_undecoded: bool,
}

/// A parsed `eth_getLogs` filter the nest could consider answering.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Filter {
    pub from: u64,
    pub to: u64,
    pub addresses: Vec<Address>,
    /// Per position, `None` for a wildcard or the alternatives allowed. Position 0 is always `Some`.
    pub topics: Vec<Option<Vec<B256>>>,
}

/// One quantity as a block number: `0x`-hex or `earliest`. Every other tag needs the upstream's
/// view of the chain, so it is not ours to resolve.
fn block_number(v: Option<&Value>) -> Result<u64, &'static str> {
    match v.and_then(Value::as_str) {
        Some("earliest") => Ok(0),
        Some(s) => {
            let hex = s.strip_prefix("0x").ok_or("block tag")?;
            if hex.is_empty() || hex.len() > 16 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err("block tag");
            }
            u64::from_str_radix(hex, 16).map_err(|_| "block number")
        }
        None => Err("block tag"),
    }
}

fn parse_word(s: &str) -> Option<B256> {
    let hex = s.strip_prefix("0x")?;
    if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let mut out = [0u8; 32];
    hex::decode_to_slice(hex, &mut out).ok()?;
    Some(B256::from(out))
}

fn parse_address(s: &str) -> Option<Address> {
    let hex = s.strip_prefix("0x")?;
    if hex.len() != 40 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let mut out = [0u8; 20];
    hex::decode_to_slice(hex, &mut out).ok()?;
    Some(Address::from(out))
}

/// The filter of an `eth_getLogs` call's `params`, or why the nest will not consider it.
pub fn parse_filter(params: &Value) -> Result<Filter, &'static str> {
    let [filter] = params.as_array().map(Vec::as_slice).ok_or("params")? else {
        return Err("params");
    };
    let obj = filter.as_object().ok_or("params")?;
    if obj.contains_key("blockHash") {
        return Err("blockHash filter");
    }
    if obj
        .keys()
        .any(|k| !matches!(k.as_str(), "fromBlock" | "toBlock" | "address" | "topics"))
    {
        return Err("unknown filter key");
    }
    let from = block_number(obj.get("fromBlock"))?;
    let to = block_number(obj.get("toBlock"))?;
    if from > to {
        return Err("empty range");
    }
    let mut addresses = Vec::new();
    let mut add = |v: &Value| -> Result<(), &'static str> {
        let a = v.as_str().and_then(parse_address).ok_or("address")?;
        if !addresses.contains(&a) {
            addresses.push(a);
        }
        Ok(())
    };
    match obj.get("address") {
        Some(Value::Array(list)) if !list.is_empty() => list.iter().try_for_each(&mut add)?,
        Some(v @ Value::String(_)) => add(v)?,
        _ => return Err("no address"),
    }
    let raw = obj
        .get("topics")
        .and_then(Value::as_array)
        .ok_or("no topic0")?;
    if raw.len() > 4 {
        return Err("topics");
    }
    let mut topics = Vec::with_capacity(raw.len());
    for t in raw {
        topics.push(match t {
            Value::Null => None,
            Value::String(s) => Some(vec![parse_word(s).ok_or("topic")?]),
            Value::Array(alts) if !alts.is_empty() => Some(
                alts.iter()
                    .map(|a| a.as_str().and_then(parse_word).ok_or("topic"))
                    .collect::<Result<Vec<_>, _>>()?,
            ),
            _ => return Err("topic"),
        });
    }
    if !matches!(topics.first(), Some(Some(_))) {
        return Err("no topic0");
    }
    Ok(Filter {
        from,
        to,
        addresses,
        topics,
    })
}

/// `0x`-hex of `n` without leading zeros, as the spec writes a quantity.
fn quantity(n: u64) -> String {
    format!("0x{n:x}")
}

fn hex_bytes(b: &[u8]) -> String {
    format!("0x{}", hex::encode(b))
}

/// Whether a log's `topics` satisfy the filter's positions: a position past the log's own topics
/// matches only a wildcard.
fn topics_match(log: &[B256], want: &[Option<Vec<B256>>]) -> bool {
    want.iter().enumerate().all(|(i, w)| match w {
        None => true,
        Some(alts) => log.get(i).is_some_and(|t| alts.contains(t)),
    })
}

/// A stored hash as 32 lowercase bytes, or `None` for anything else.
fn hash_of(s: &str) -> Option<B256> {
    parse_word(s)
}

/// The spec's log object for `row`, rebuilt through `decoder`, or `None` when it cannot be exact.
fn log_object(
    decoder: &EventDecoder,
    row: &DecodedRow,
    tx_index_of: &dyn Fn(u64, u64) -> Option<u64>,
    want: &[Option<Vec<B256>>],
) -> Result<Option<Value>, &'static str> {
    let (topics, data) = decoder
        .encode_log(&row.params)
        .ok_or("a log that cannot be rebuilt exactly")?;
    if !topics_match(&topics, want) {
        return Ok(None);
    }
    // Only after the topic filter: a log the caller did not ask for need not have an index. The
    // sidecar's `None` is "unknown", never 0: forward rather than invent a position.
    let tx_index = tx_index_of(row.block_number, row.log_index)
        .ok_or("a log without a known transactionIndex")?;
    let block_hash = hash_of(&row.block_hash).ok_or("a block hash that is not 32 bytes")?;
    let tx_hash = hash_of(&row.tx_hash).ok_or("a transaction hash that is not 32 bytes")?;
    let mut o = Map::new();
    o.insert(
        "address".into(),
        json!(hex_bytes(decoder.contract.as_slice())),
    );
    o.insert("blockHash".into(), json!(hex_bytes(block_hash.as_slice())));
    o.insert("blockNumber".into(), json!(quantity(row.block_number)));
    o.insert("data".into(), json!(hex_bytes(&data)));
    o.insert("logIndex".into(), json!(quantity(row.log_index)));
    o.insert("removed".into(), json!(false));
    o.insert(
        "topics".into(),
        Value::Array(
            topics
                .iter()
                .map(|t| json!(hex_bytes(t.as_slice())))
                .collect(),
        ),
    );
    o.insert(
        "transactionHash".into(),
        json!(hex_bytes(tx_hash.as_slice())),
    );
    o.insert("transactionIndex".into(), json!(quantity(tx_index)));
    Ok(Some(Value::Object(o)))
}

/// How long one `eth_chainId` check of an explicit upstream may take.
const CHAIN_ID_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Refuse any of `urls` that is not on chain `expected`, or whose chain cannot be read. An upstream
/// the operator named for forwarding is not in the indexing pool, so nothing else has checked it: a
/// mainnet nest forwarding `eth_call` to another chain would answer wrongly with no error. Unlike
/// the indexing pool, an unreachable upstream is refused too, since this route has no fallback.
pub async fn verify_upstreams(urls: &[String], expected: u64) -> anyhow::Result<()> {
    let client = reqwest::Client::builder()
        .timeout(CHAIN_ID_TIMEOUT)
        .user_agent(concat!("nuthatch/", env!("CARGO_PKG_VERSION")))
        .build()?;
    for url in urls {
        let shown = crate::rpc::redact_url(url);
        let body = json!({"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]});
        let reply: Value = client
            .post(url)
            .json(&body)
            .send()
            .await
            .map_err(|e| anyhow::anyhow!("--json-rpc-upstream {shown} did not answer eth_chainId: {}", e.without_url()))?
            .json()
            .await
            .map_err(|_| anyhow::anyhow!("--json-rpc-upstream {shown} answered eth_chainId with something that is not JSON"))?;
        let got = reply
            .get("result")
            .and_then(Value::as_str)
            .and_then(|h| u64::from_str_radix(h.trim_start_matches("0x"), 16).ok())
            .ok_or_else(|| {
                anyhow::anyhow!("--json-rpc-upstream {shown} gave no readable chain id")
            })?;
        if got != expected {
            anyhow::bail!(
                "--json-rpc-upstream {shown} is on chain {got}, but this nest indexes chain {expected}; \
                 /rpc is not served. Point it at a node for chain {expected}"
            );
        }
    }
    Ok(())
}

/// The JSON-RPC node a nest serves: what it can answer itself, and where the rest goes.
pub struct Node {
    upstream: Vec<String>,
    client: reqwest::Client,
    registry: Arc<DecodeRegistry>,
    schemas: HashMap<String, TableSchema>,
    /// Each declared contract's own `start_block`; `None` where it declared none.
    starts: HashMap<Address, Option<u64>>,
    /// Requests this node answered itself and forwarded, as `/metrics` counts them process-wide.
    local: std::sync::atomic::AtomicU64,
    forwarded: std::sync::atomic::AtomicU64,
}

impl Node {
    pub fn new(
        upstream: Vec<String>,
        registry: Arc<DecodeRegistry>,
        schemas: &[TableSchema],
        contracts: &[crate::config::Contract],
    ) -> anyhow::Result<Node> {
        let mut starts = HashMap::new();
        for c in contracts {
            let a = nuthatch_core::nest_config::parse_address(&c.address)?;
            // A contract declared twice is held only from the later start.
            let start = c.start_block;
            starts
                .entry(a)
                .and_modify(|s: &mut Option<u64>| *s = (*s).max(start))
                .or_insert(start);
        }
        crate::metrics::METRICS.json_rpc_enabled();
        Ok(Node {
            upstream,
            client: reqwest::Client::builder()
                .timeout(UPSTREAM_TIMEOUT)
                .user_agent(concat!("nuthatch/", env!("CARGO_PKG_VERSION")))
                .build()?,
            registry,
            schemas: schemas
                .iter()
                .map(|t| (t.table.clone(), t.clone()))
                .collect(),
            starts,
            local: Default::default(),
            forwarded: Default::default(),
        })
    }

    /// How many requests this node answered itself, and how many it forwarded.
    pub fn counts(&self) -> (u64, u64) {
        use std::sync::atomic::Ordering::Relaxed;
        (self.local.load(Relaxed), self.forwarded.load(Relaxed))
    }

    /// The decoders that hold `f`'s rows, or why the nest cannot answer it.
    pub fn eligible(&self, f: &Filter, cov: &Coverage) -> Result<Vec<&EventDecoder>, &'static str> {
        if cov.undecoded {
            return Err("a log failed to decode");
        }
        if cov.range_undecoded {
            return Err("a log in this range failed to decode");
        }
        let nest_start = cov.start.ok_or("no recorded start block")?;
        if f.to > cov.sealed_through {
            return Err("range past sealed history");
        }
        let topic0s = f.topics[0].as_ref().ok_or("no topic0")?;
        let mut out: Vec<&EventDecoder> = Vec::new();
        for a in &f.addresses {
            let own = self.starts.get(a).ok_or("address not in the nest")?;
            if f.from < nest_start.max(own.unwrap_or(0)) {
                return Err("range before the nest's start");
            }
            for t in topic0s {
                let mut held = self
                    .registry
                    .contract_decoders()
                    .filter(|d| d.contract == *a && d.topic0 == *t);
                match (held.next(), held.next()) {
                    (Some(d), None) => out.push(d),
                    (None, _) => return Err("topic0 is not a stored event"),
                    _ => return Err("topic0 is stored twice for an address"),
                }
            }
        }
        Ok(out)
    }

    /// The logs of `f` from sealed segments under `dir`, sorted by block then log index, or `None`
    /// to forward: a segment unreadable or reaching past the watermark, a row that cannot be
    /// rebuilt exactly or has no transaction index in the sidecar, or more logs than [`MAX_LOCAL_LOGS`].
    pub fn read(
        &self,
        dir: &std::path::Path,
        f: &Filter,
        decoders: &[&EventDecoder],
        sealed_through: u64,
        tx_index_of: &dyn Fn(u64, u64) -> Option<u64>,
    ) -> Option<Vec<Value>> {
        let manifest = crate::seal::load_manifest(dir)
            .map_err(|e| tracing::warn!("json-rpc: no catalogue to read: {e:#}"))
            .ok()?;
        let mut hits: Vec<(u64, u64, Value)> = Vec::new();
        let mut seen: HashSet<(String, u64, u64)> = HashSet::new();
        for decoder in decoders {
            let schema = self.schemas.get(&decoder.table)?;
            let Some(segments) = manifest.tables.get(&decoder.table) else {
                continue;
            };
            for segment in segments {
                if segment.to_block < f.from || segment.from_block > f.to {
                    continue;
                }
                // Rows above the watermark are also in hot; this segment is not the whole of them.
                if segment.to_block > sealed_through {
                    return None;
                }
                let mut failed = None;
                let read = crate::seal::visit_segment_rows(
                    dir,
                    segment,
                    schema,
                    Some(&|b| b >= f.from && b <= f.to),
                    &mut |row| {
                        if row.address != hex_bytes(decoder.contract.as_slice()) {
                            return Ok(());
                        }
                        if !seen.insert((row.table.clone(), row.block_number, row.log_index)) {
                            return Ok(());
                        }
                        match log_object(decoder, &row, tx_index_of, &f.topics) {
                            Ok(Some(v)) => hits.push((row.block_number, row.log_index, v)),
                            Ok(None) => {}
                            Err(why) => {
                                failed = Some(why);
                                anyhow::bail!("{why}");
                            }
                        }
                        Ok(())
                    },
                );
                if let Err(e) = read {
                    tracing::info!(
                        "json-rpc: forwarding, {}",
                        failed.map_or_else(
                            || format!("a segment did not read: {e:#}"),
                            str::to_owned
                        )
                    );
                    return None;
                }
                if hits.len() > MAX_LOCAL_LOGS {
                    return None;
                }
            }
        }
        hits.sort_by_key(|(b, l, _)| (*b, *l));
        // A decoder pair (table) is visited once per address-and-topic0 it was listed under.
        hits.dedup_by_key(|(b, l, _)| (*b, *l));
        Some(hits.into_iter().map(|(_, _, v)| v).collect())
    }

    /// POST `body` to the first upstream that answers at all. `None` is an empty reply (what a
    /// notification gets); an `Err` means no upstream gave a JSON answer.
    async fn post(&self, body: &Value) -> Result<(StatusCode, Option<Value>), String> {
        let mut last = String::from("no upstream is configured");
        for url in &self.upstream {
            let sent = self.client.post(url).json(body).send().await;
            let reply = match sent {
                Ok(r) => r,
                // `without_url`: the endpoint usually carries a key, and this text is logged.
                Err(e) => {
                    last = format!("upstream unreachable: {}", e.without_url());
                    continue;
                }
            };
            let status =
                StatusCode::from_u16(reply.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
            let bytes = match reply.bytes().await {
                Ok(b) => b,
                Err(e) => {
                    last = format!("upstream unreachable: {}", e.without_url());
                    continue;
                }
            };
            if bytes.iter().all(u8::is_ascii_whitespace) {
                return Ok((status, None));
            }
            match serde_json::from_slice::<Value>(&bytes) {
                Ok(v) => return Ok((status, Some(v))),
                Err(_) => last = format!("upstream answered {status} with a body that is not JSON"),
            }
        }
        Err(last)
    }
}

fn error_object(id: Value, code: i64, message: &str) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } })
}

/// The id a response to `item` echoes: its own when it is a string, number or null, else null.
fn id_of(item: &Value) -> Value {
    match item.get("id") {
        Some(v @ (Value::String(_) | Value::Number(_))) => v.clone(),
        _ => Value::Null,
    }
}

/// `-32600` when `item` is not a request object with a method.
fn invalid(item: &Value) -> Option<Value> {
    match item.get("method") {
        Some(Value::String(_)) if item.is_object() => None,
        _ => Some(error_object(id_of(item), -32600, "Invalid Request")),
    }
}

/// `POST /rpc`.
pub async fn route(State(s): State<crate::serve::AppState>, body: Bytes) -> Response {
    let Some(node) = s.json_rpc.clone() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let parsed: Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(_) => {
            return reply(
                StatusCode::OK,
                error_object(Value::Null, -32700, "Parse error"),
            )
        }
    };
    let (items, batch) = match parsed {
        Value::Array(list) if list.is_empty() => {
            return reply(
                StatusCode::OK,
                error_object(Value::Null, -32600, "Invalid Request"),
            )
        }
        Value::Array(list) if list.len() > MAX_BATCH => {
            return reply(
                StatusCode::OK,
                error_object(Value::Null, -32600, "batch too large"),
            )
        }
        Value::Array(list) => (list, true),
        single => (vec![single], false),
    };

    let mut out: Vec<Option<Value>> = vec![None; items.len()];
    let mut forward: Vec<usize> = Vec::new();
    for (i, item) in items.iter().enumerate() {
        if let Some(err) = invalid(item) {
            out[i] = Some(err);
            continue;
        }
        let method = item["method"].as_str().unwrap_or_default();
        let is_call = item.get("id").is_some();
        if method == "eth_getLogs" && is_call {
            let params = item.get("params").cloned().unwrap_or(Value::Null);
            match local_logs(&s, &node, &params).await {
                Ok(logs) => {
                    note(&node, method, Some(&params), true, "");
                    out[i] = Some(json!({ "jsonrpc": "2.0", "id": id_of(item), "result": logs }));
                    continue;
                }
                Err(why) => note(&node, method, Some(&params), false, why),
            }
        } else {
            note(
                &node,
                method,
                item.get("params"),
                false,
                "not answered by a nest",
            );
        }
        forward.push(i);
    }

    let mut status = StatusCode::OK;
    if !forward.is_empty() {
        let sent = if batch {
            Value::Array(forward.iter().map(|&i| items[i].clone()).collect())
        } else {
            items[forward[0]].clone()
        };
        match node.post(&sent).await {
            Ok((st, answer)) => {
                status = st;
                match answer {
                    Some(Value::Array(mut answers)) if batch => {
                        for &i in &forward {
                            let id = items[i].get("id");
                            let at = answers.iter().position(|a| a.get("id") == id);
                            out[i] = match (at, id) {
                                (Some(at), Some(_)) => Some(answers.remove(at)),
                                (_, None) => None,
                                _ => Some(error_object(
                                    id_of(&items[i]),
                                    -32603,
                                    "the upstream gave no answer to this request",
                                )),
                            };
                        }
                    }
                    Some(answer) if batch => {
                        // One object for a whole batch: the upstream refused it as a whole.
                        for &i in &forward {
                            if items[i].get("id").is_some() {
                                out[i] = Some(answer.clone());
                            }
                        }
                    }
                    answer => out[forward[0]] = answer,
                }
            }
            Err(why) => {
                tracing::warn!("json-rpc: {why}");
                for &i in &forward {
                    if items[i].get("id").is_some() {
                        out[i] = Some(error_object(id_of(&items[i]), -32603, &why));
                    }
                }
            }
        }
    }

    let answers: Vec<Value> = out.into_iter().flatten().collect();
    if batch {
        if answers.is_empty() {
            return StatusCode::NO_CONTENT.into_response();
        }
        reply(status, Value::Array(answers))
    } else {
        match answers.into_iter().next() {
            Some(v) => reply(status, v),
            None => StatusCode::NO_CONTENT.into_response(),
        }
    }
}

fn reply(status: StatusCode, body: Value) -> Response {
    (status, axum::Json(body)).into_response()
}

/// One log line and one count per request: what answered it, the method and the block range. The
/// upstream's address never appears.
fn note(node: &Node, method: &str, params: Option<&Value>, local: bool, why: &str) {
    crate::metrics::METRICS.inc_json_rpc(local);
    let counter = if local { &node.local } else { &node.forwarded };
    counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let range = params
        .filter(|_| method == "eth_getLogs")
        .and_then(|p| p.get(0))
        .map(|f| {
            let show = |k: &str| {
                f.get(k)
                    .and_then(Value::as_str)
                    .map_or_else(|| "?".to_string(), |s| s.chars().take(18).collect())
            };
            format!("{}..{}", show("fromBlock"), show("toBlock"))
        })
        .unwrap_or_else(|| "-".into());
    let method: String = method
        .chars()
        .filter(|c| c.is_ascii_graphic())
        .take(64)
        .collect();
    let answer = if local { "local" } else { "forwarded" };
    if why.is_empty() {
        tracing::info!("json-rpc {answer} method={method} range={range}");
    } else {
        tracing::info!("json-rpc {answer} method={method} range={range} reason=\"{why}\"");
    }
}

/// The local answer to an `eth_getLogs`'s `params`, or why it is forwarded.
async fn local_logs(
    s: &crate::serve::AppState,
    node: &Arc<Node>,
    params: &Value,
) -> Result<Vec<Value>, &'static str> {
    let filter = parse_filter(params)?;
    let start = s
        .store
        .get_meta("start_block")
        .ok()
        .flatten()
        .and_then(|v| v.parse().ok());
    // Fail closed: a marker that cannot be read is a range that is not proven complete.
    let range_undecoded = s
        .store
        .has_undecoded_in(filter.from, filter.to)
        .unwrap_or(true);
    let cov = Coverage {
        range_undecoded,
        start,
        sealed_through: s.store.sealed_through(),
        // This nest's own count where the runtime names it; a solo nest is the whole process.
        undecoded: match &s.runtime_health {
            Some((name, _)) => crate::metrics::METRICS.nest(name).undecoded_total(),
            None => crate::metrics::METRICS.undecoded_total(),
        } > 0,
    };
    node.eligible(&filter, &cov)?;
    let (node, dir, sealed) = (node.clone(), s.dir.clone(), cov.sealed_through);
    let store = s.store.clone();
    crate::seal::spawn_blocking(move || {
        let decoders = node.eligible(&filter, &cov).ok()?;
        // A point read per log that passed the filter, so memory follows the (capped) answer and not
        // the width of the range. A read that fails or finds nothing means unknown: forward.
        let tx_index_of = |block: u64, log_index: u64| {
            store
                .tx_index_for(block, log_index)
                .map_err(|e| tracing::warn!("json-rpc: no tx_index sidecar to read: {e:#}"))
                .ok()
                .flatten()
        };
        node.read(&dir, &filter, &decoders, sealed, &tx_index_of)
    })
    .await
    .ok()
    .flatten()
    .ok_or("the rows could not be answered exactly")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rpc::Log;
    use alloy_primitives::keccak256;
    use std::sync::Mutex;

    const STAKING: &str = "0xF55041E37E12cD407ad00CE2910B8269B01263b9";
    const OTHER: &str = "0x1111111111111111111111111111111111111111";
    const ABI: &str = r#"[
      {"type":"event","name":"DelegationTransferredToL2","inputs":[
        {"name":"delegator","type":"address","indexed":true},
        {"name":"l2Delegator","type":"address","indexed":true},
        {"name":"indexer","type":"address","indexed":true},
        {"name":"l2Indexer","type":"address","indexed":false},
        {"name":"transferredDelegationTokens","type":"uint256","indexed":false}]},
      {"type":"event","name":"Note","inputs":[
        {"name":"who","type":"address","indexed":true},
        {"name":"memo","type":"string","indexed":false},
        {"name":"tags","type":"uint256[]","indexed":false}]}
    ]"#;
    const SIG: &str = "DelegationTransferredToL2(address,address,address,address,uint256)";

    fn word(n: u64) -> String {
        format!("{n:064x}")
    }
    fn who(n: u64) -> String {
        format!("0x{:0>64x}", n)
    }
    fn topic0() -> String {
        format!("0x{}", hex::encode(keccak256(SIG)))
    }

    /// The raw log the chain would carry, and the spec object an upstream returns for it.
    fn raw_log(block: u64, log_index: u64, delegator: u64, tx_index: Option<u64>) -> (Log, Value) {
        let data = format!("0x{}{}", word(0xabcd), word(1_000_000 + block));
        let topics = vec![topic0(), who(delegator), who(0x2222), who(0x3333)];
        let block_hash = format!("0x{:0>64x}", block + 0xb10c_0000);
        let tx_hash = format!("0x{:0>64x}", block * 1000 + log_index + 0x7000_0000);
        let log = Log {
            address: STAKING.to_lowercase(),
            topics: topics.clone(),
            data: data.clone(),
            block_number: block,
            block_hash: block_hash.clone(),
            tx_hash: tx_hash.clone(),
            log_index,
            tx_index,
        };
        let upstream = json!({
            "address": STAKING.to_lowercase(), "topics": topics, "data": data,
            "blockNumber": format!("0x{block:x}"), "blockHash": block_hash,
            "transactionHash": tx_hash, "transactionIndex": format!("0x{:x}", tx_index.unwrap_or(0)),
            "logIndex": format!("0x{log_index:x}"), "removed": false,
        });
        (log, upstream)
    }

    struct Mock {
        url: String,
        seen: Arc<Mutex<Vec<Value>>>,
        logs: Arc<Mutex<Value>>,
        fail_logs: Arc<std::sync::atomic::AtomicBool>,
    }

    /// An upstream node that records every request it receives.
    async fn mock() -> Mock {
        use std::sync::atomic::Ordering::Relaxed;
        let seen = Arc::new(Mutex::new(Vec::<Value>::new()));
        let logs = Arc::new(Mutex::new(json!([])));
        let fail_logs = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (s2, l2, f2) = (seen.clone(), logs.clone(), fail_logs.clone());
        let answer = move |req: Value| -> Value {
            s2.lock().unwrap().push(req.clone());
            let id = req["id"].clone();
            let result = match req["method"].as_str().unwrap_or("") {
                "eth_chainId" => json!("0x1"),
                "eth_blockNumber" => json!("0x64"),
                "net_version" => json!("1"),
                "eth_getLogs" if f2.load(Relaxed) => {
                    return json!({"jsonrpc":"2.0","id":id,"error":{"code":-32000,"message":"logs are down"}})
                }
                "eth_getLogs" => l2.lock().unwrap().clone(),
                _ => {
                    return json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"the method does not exist"}})
                }
            };
            json!({"jsonrpc":"2.0","id":id,"result":result})
        };
        let app = axum::Router::new().route(
            "/",
            axum::routing::post(move |axum::Json(body): axum::Json<Value>| {
                let answer = answer.clone();
                async move {
                    axum::Json(match body {
                        Value::Array(list) => Value::Array(list.into_iter().map(&answer).collect()),
                        one => answer(one),
                    })
                }
            }),
        );
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", l.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(l, app).await });
        Mock {
            url,
            seen,
            logs,
            fail_logs,
        }
    }

    impl Mock {
        fn methods(&self) -> Vec<String> {
            self.seen
                .lock()
                .unwrap()
                .iter()
                .map(|r| r["method"].as_str().unwrap_or("").to_string())
                .collect()
        }
        fn getlogs(&self) -> usize {
            self.methods()
                .iter()
                .filter(|m| *m == "eth_getLogs")
                .count()
        }
    }

    struct Fixture {
        _dir: tempfile::TempDir,
        nest: String,
        node: Arc<Node>,
        mock: Mock,
        expected: Vec<Value>,
    }

    /// A nest with the Graph staking contract declared from block 100, sealed through 200 with logs
    /// at 120, 150 and 150 (two in one block), and a mock upstream holding the same logs.
    async fn fixture(tx_index_on_150: Option<u64>) -> Fixture {
        fixture_with(tx_index_on_150, &[]).await
    }

    /// [`fixture`] over a store that, in an earlier run, recorded a decode failure in each of `bad`.
    async fn fixture_with(tx_index_on_150: Option<u64>, bad: &[u64]) -> Fixture {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("abis")).unwrap();
        std::fs::write(dir.path().join("abis/staking.json"), ABI).unwrap();
        std::fs::write(
            dir.path().join("nuthatch.toml"),
            format!(
                "[nest]\nname = \"t\"\nchain = \"mainnet\"\nchain_id = 1\nrpc_urls = []\nschema_version = 1\n\n\
                 [[contracts]]\nalias = \"staking\"\naddress = \"{STAKING}\"\nstart_block = 100\nabi = \"abis/staking.json\"\n"
            ),
        )
        .unwrap();
        let config = crate::config::Config::load(dir.path()).unwrap();
        let registry = Arc::new(crate::registry::from_nest(dir.path(), &config).unwrap());
        let made = [
            raw_log(120, 3, 0xaa, Some(7)),
            raw_log(150, 1, 0xbb, tx_index_on_150),
            raw_log(150, 4, 0xaa, Some(2)),
        ];
        let rows: Vec<String> = made
            .iter()
            .map(|(log, _)| {
                registry
                    .decode(log)
                    .unwrap()
                    .expect("a declared event decodes")
                    .to_json()
                    .to_string()
            })
            .collect();
        crate::seal::seal_range(dir.path(), &rows, 100, 200).unwrap();
        let mock = mock().await;
        *mock.logs.lock().unwrap() = Value::Array(made.iter().map(|(_, u)| u.clone()).collect());
        let schema = registry.schema();
        let node = Arc::new(
            Node::new(
                vec![mock.url.clone()],
                registry.clone(),
                &schema,
                &config.contracts,
            )
            .unwrap(),
        );
        {
            // The earlier run: it records the failure and exits, closing the store.
            let before = crate::store::Store::open(&dir.path().join("t.redb")).unwrap();
            crate::store::HotStore::mark_undecoded_blocks(&before, bad).unwrap();
        }
        let mut state = crate::serve::bare_state(dir.path());
        state.store.set_meta("start_block", "100").unwrap();
        state.store.set_meta("sealed_through", "200").unwrap();
        // What ingestion records beside the hot store (#3278): the source's transactionIndex per log,
        // absent for a log whose source gave none.
        let known: Vec<(u64, u64, u64)> = made
            .iter()
            .filter_map(|(l, _)| l.tx_index.map(|t| (l.block_number, l.log_index, t)))
            .collect();
        state.store.replace_tx_indexes(100, 200, &known).unwrap();
        state.tables = Arc::new(schema);
        // A name of its own: the process-wide undecoded count is moved by every indexer test.
        state.runtime_health = Some((
            format!("json-rpc-{}", dir.path().display()),
            Arc::new(crate::health::RuntimeHealth::new()),
        ));
        state.json_rpc = Some(node.clone());
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let nest = format!("http://{}/rpc", l.local_addr().unwrap());
        let app = crate::serve::router(crate::serve::SharedNest::new(state));
        tokio::spawn(async move { axum::serve(l, app).await });
        Fixture {
            expected: made.iter().map(|(_, u)| u.clone()).collect(),
            _dir: dir,
            nest,
            node,
            mock,
        }
    }

    async fn call(f: &Fixture, body: Value) -> Value {
        reqwest::Client::new()
            .post(&f.nest)
            .json(&body)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap()
    }

    fn get_logs(id: u64, filter: Value) -> Value {
        json!({"jsonrpc":"2.0","id":id,"method":"eth_getLogs","params":[filter]})
    }

    fn covered() -> Value {
        json!({"fromBlock":"0x64","toBlock":"0xc8","address":STAKING,"topics":[topic0()]})
    }

    /// A decode failure recorded before a restart (the in-memory count is zero again) keeps the
    /// affected range going upstream; a range without one is still answered by the nest.
    #[tokio::test]
    async fn an_explicit_upstream_must_be_on_the_nests_chain() {
        let m = mock().await; // answers eth_chainId with 0x1
        verify_upstreams(std::slice::from_ref(&m.url), 1)
            .await
            .expect("matching chain serves");
        let e = verify_upstreams(std::slice::from_ref(&m.url), 42161)
            .await
            .unwrap_err();
        assert!(
            format!("{e}").contains("is on chain 1, but this nest indexes chain 42161"),
            "{e}"
        );
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead = format!("http://{}", l.local_addr().unwrap());
        drop(l);
        let e = verify_upstreams(&[dead], 1).await.unwrap_err();
        assert!(format!("{e}").contains("did not answer eth_chainId"), "{e}");
    }

    #[tokio::test]
    async fn a_decode_failure_recorded_before_a_restart_forwards_its_range() {
        let f = fixture_with(Some(5), &[150]).await;
        let hit = call(&f, get_logs(1, covered())).await;
        assert_eq!(f.mock.getlogs(), 1, "the range holds a failure: forwarded");
        assert_eq!(hit["result"].as_array().unwrap().len(), 3);
        let clean =
            json!({"fromBlock":"0x64","toBlock":"0x8c","address":STAKING,"topics":[topic0()]});
        let got = call(&f, get_logs(2, clean)).await;
        assert_eq!(f.mock.getlogs(), 1, "a range with no failure stays local");
        assert_eq!(got["result"].as_array().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_covered_filter_is_answered_from_the_nest_and_equals_the_upstream() {
        let f = fixture(Some(5)).await;
        // The upstream is made to fail this method: only the nest can answer.
        f.mock
            .fail_logs
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let got = call(&f, get_logs(9, covered())).await;
        assert_eq!(got["id"], 9);
        assert_eq!(got["result"], Value::Array(f.expected.clone()), "{got}");
        assert_eq!(f.mock.getlogs(), 0, "the upstream was not asked");
        assert_eq!(f.node.counts(), (1, 0));
        // And the upstream's own answer for the same filter is the same JSON.
        f.mock
            .fail_logs
            .store(false, std::sync::atomic::Ordering::Relaxed);
        let mut off = covered();
        off["toBlock"] = json!("latest");
        let theirs = call(&f, get_logs(9, off)).await;
        assert_eq!(theirs["result"], got["result"]);
        assert_eq!(f.node.counts(), (1, 1));
    }

    #[tokio::test]
    async fn address_arrays_topic_positions_and_alternatives_filter_like_a_node() {
        let f = fixture(Some(5)).await;
        let want = |ix: &[usize]| Value::Array(ix.iter().map(|&i| f.expected[i].clone()).collect());
        let mut q = covered();
        q["address"] = json!([STAKING.to_lowercase()]);
        q["topics"] = json!([[topic0()], who(0xaa), null, null]);
        assert_eq!(
            call(&f, get_logs(1, q.clone())).await["result"],
            want(&[0, 2])
        );
        q["topics"] = json!([topic0(), [who(0xbb), who(0xaa)]]);
        assert_eq!(
            call(&f, get_logs(1, q.clone())).await["result"],
            want(&[0, 1, 2])
        );
        q["topics"] = json!([topic0(), who(0xcc)]);
        assert_eq!(call(&f, get_logs(1, q.clone())).await["result"], json!([]));
        q["fromBlock"] = json!("0x78");
        q["toBlock"] = json!("0x96");
        q["topics"] = json!([topic0()]);
        assert_eq!(
            call(&f, get_logs(1, q.clone())).await["result"],
            want(&[0, 1, 2])
        );
        // Bounds are inclusive: the range starting one block later leaves the first log out.
        q["fromBlock"] = json!("0x79");
        assert_eq!(call(&f, get_logs(1, q)).await["result"], want(&[1, 2]));
        assert_eq!(f.mock.getlogs(), 0);
        assert_eq!(f.node.counts(), (5, 0));
    }

    #[tokio::test]
    async fn what_the_nest_cannot_prove_is_forwarded_whole() {
        let f = fixture(Some(5)).await;
        let cases = [
            ("one block past sealed history", json!({"toBlock":"0xc9"})),
            (
                "one block before the contract's start",
                json!({"fromBlock":"0x63"}),
            ),
            (
                "an address the nest does not hold",
                json!({"address":OTHER}),
            ),
            (
                "one address in a list is not held",
                json!({"address":[STAKING, OTHER]}),
            ),
            ("no topic0", json!({"topics":[null, who(0xaa)]})),
            ("no topics at all", json!({"topics":[]})),
            (
                "an event the nest does not store",
                json!({"topics":[who(1)]}),
            ),
            (
                "one alternative that is not stored",
                json!({"topics":[[topic0(), who(1)]]}),
            ),
            ("a tag", json!({"toBlock":"latest"})),
            ("finalized", json!({"toBlock":"finalized"})),
            ("a block hash", json!({"blockHash": who(5)})),
            ("no address", json!({"address": null})),
        ];
        for (n, (why, patch)) in cases.iter().enumerate() {
            let mut q = covered();
            for (k, v) in patch.as_object().unwrap() {
                if v.is_null() {
                    q.as_object_mut().unwrap().remove(k);
                } else {
                    q[k] = v.clone();
                }
            }
            if patch.get("blockHash").is_some() {
                q.as_object_mut().unwrap().remove("fromBlock");
                q.as_object_mut().unwrap().remove("toBlock");
            }
            *f.mock.logs.lock().unwrap() = json!([{"from":"upstream","case":n}]);
            let got = call(&f, get_logs(n as u64, q.clone())).await;
            assert_eq!(
                got["result"],
                json!([{"from":"upstream","case":n}]),
                "{why}: {got}"
            );
            assert_eq!(f.mock.getlogs(), n + 1, "{why}: the upstream saw it");
            // The request the upstream saw is the caller's, whole.
            assert_eq!(
                f.mock.seen.lock().unwrap().last().unwrap()["params"][0],
                q,
                "{why}"
            );
        }
        assert_eq!(f.node.counts(), (0, cases.len() as u64));
    }

    #[tokio::test]
    async fn a_row_without_a_transaction_index_forwards_the_whole_request() {
        let f = fixture(None).await;
        let got = call(&f, get_logs(1, covered())).await;
        assert_eq!(f.mock.getlogs(), 1, "{got}");
        assert_eq!(f.node.counts(), (0, 1));
        // A range that does not reach the row without one is still answered here.
        let mut q = covered();
        q["toBlock"] = json!("0x8c");
        let got = call(&f, get_logs(2, q)).await;
        assert_eq!(got["result"], json!([f.expected[0]]));
        assert_eq!(f.mock.getlogs(), 1);
    }

    #[tokio::test]
    async fn other_methods_go_upstream_unchanged_and_errors_pass_through() {
        let f = fixture(Some(5)).await;
        let req = |id: u64, m: &str| json!({"jsonrpc":"2.0","id":id,"method":m,"params":[]});
        assert_eq!(
            call(&f, req(1, "eth_chainId")).await,
            json!({"jsonrpc":"2.0","id":1,"result":"0x1"})
        );
        assert_eq!(call(&f, req(2, "eth_blockNumber")).await["result"], "0x64");
        let err = call(&f, req(3, "eth_getBalance")).await;
        assert_eq!(err["error"]["code"], -32601);
        assert_eq!(err["id"], 3);
        assert_eq!(
            f.mock.methods(),
            ["eth_chainId", "eth_blockNumber", "eth_getBalance"]
        );
        assert_eq!(f.node.counts(), (0, 3));
    }

    #[tokio::test]
    async fn a_mixed_batch_answers_locally_and_upstream_in_request_order() {
        let f = fixture(Some(5)).await;
        let mut past = covered();
        past["toBlock"] = json!("0xc9");
        *f.mock.logs.lock().unwrap() = json!(["upstream"]);
        let got = call(
            &f,
            json!([
                {"jsonrpc":"2.0","id":"a","method":"eth_chainId","params":[]},
                get_logs(2, covered()),
                get_logs(3, past),
                {"jsonrpc":"2.0","id":4,"method":"eth_blockNumber"},
                7,
            ]),
        )
        .await;
        let got = got.as_array().unwrap();
        assert_eq!(got.len(), 5, "{got:?}");
        assert_eq!(
            (got[0]["id"].clone(), got[0]["result"].clone()),
            (json!("a"), json!("0x1"))
        );
        assert_eq!(got[1]["result"], Value::Array(f.expected.clone()));
        assert_eq!(got[2]["result"], json!(["upstream"]));
        assert_eq!(got[3]["result"], "0x64");
        assert_eq!(got[4]["error"]["code"], -32600);
        assert_eq!(got[4]["id"], Value::Null);
        // One batch went upstream, holding only what the nest did not answer.
        let seen = f.mock.seen.lock().unwrap();
        assert_eq!(seen.len(), 3, "{seen:?}");
        assert_eq!(f.node.counts(), (1, 3));
    }

    #[tokio::test]
    async fn malformed_input_gets_json_rpc_errors() {
        let f = fixture(Some(5)).await;
        let raw = |body: &str| {
            let c = reqwest::Client::new();
            let (url, body) = (f.nest.clone(), body.to_string());
            async move {
                c.post(url)
                    .body(body)
                    .send()
                    .await
                    .unwrap()
                    .json::<Value>()
                    .await
                    .unwrap()
            }
        };
        assert_eq!(raw("{not json").await["error"]["code"], -32700);
        assert_eq!(raw("[]").await["error"]["code"], -32600);
        let one = raw(r#"{"jsonrpc":"2.0","id":5,"params":[]}"#).await;
        assert_eq!(
            (one["error"]["code"].clone(), one["id"].clone()),
            (json!(-32600), json!(5))
        );
        assert_eq!(raw("3").await["error"]["code"], -32600);
        assert!(f.mock.methods().is_empty());
    }

    #[tokio::test]
    async fn an_unreachable_upstream_is_an_error_object_naming_no_url() {
        let f = fixture(Some(5)).await;
        let dead = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/secret-key", dead.local_addr().unwrap());
        drop(dead);
        let node = Node::new(vec![url.clone()], f.node.registry.clone(), &[], &[]).unwrap();
        let err = node.post(&json!({"id":1})).await.unwrap_err();
        assert!(
            !err.contains("secret-key") && !err.contains("127.0.0.1"),
            "{err}"
        );
    }

    #[test]
    fn filters_parse_the_way_a_node_reads_them() {
        let p = |v: Value| parse_filter(&json!([v]));
        let t = topic0();
        let ok = p(json!({"fromBlock":"0x1","toBlock":"0x2","address":[STAKING, STAKING],"topics":[t.clone(), null, [who(1), who(2)]]})).unwrap();
        assert_eq!(
            (ok.from, ok.to, ok.addresses.len(), ok.topics.len()),
            (1, 2, 1, 3)
        );
        assert_eq!(ok.topics[1], None);
        assert_eq!(ok.topics[2].as_ref().unwrap().len(), 2);
        let earliest = p(
            json!({"fromBlock":"earliest","toBlock":"0x2","address":STAKING,"topics":[t.clone()]}),
        )
        .unwrap();
        assert_eq!(earliest.from, 0);
        for (bad, why) in [
            (
                json!({"fromBlock":"0x1","toBlock":"0x2","address":STAKING}),
                "no topics",
            ),
            (
                json!({"fromBlock":"0x2","toBlock":"0x1","address":STAKING,"topics":[t.clone()]}),
                "backwards",
            ),
            (
                json!({"fromBlock":"1","toBlock":"0x2","address":STAKING,"topics":[t.clone()]}),
                "decimal",
            ),
            (
                json!({"fromBlock":"0x1","toBlock":"0x2","address":STAKING,"topics":[t.clone()],"x":1}),
                "unknown key",
            ),
            (
                json!({"fromBlock":"0x1","toBlock":"0x2","address":"0x12","topics":[t.clone()]}),
                "short address",
            ),
            (
                json!({"fromBlock":"0x1","toBlock":"0x2","address":[],"topics":[t.clone()]}),
                "empty address list",
            ),
            (
                json!({"fromBlock":"0x1","toBlock":"0x2","address":STAKING,"topics":[t.clone(), [], null]}),
                "empty alternatives",
            ),
            (
                json!({"fromBlock":"0x1","toBlock":"0x2","address":STAKING,"topics":[t.clone(), null, null, null, null]}),
                "five topics",
            ),
            (
                json!({"fromBlock":"0x1","toBlock":"0x2","address":STAKING,"topics":[[]]}),
                "empty topic0",
            ),
        ] {
            assert!(p(bad).is_err(), "{why}");
        }
        assert!(parse_filter(&json!([])).is_err());
        assert!(parse_filter(&json!({})).is_err());
    }

    #[tokio::test]
    async fn eligibility_is_decided_on_coverage_address_and_topic() {
        let f = fixture(Some(5)).await;
        let cov = Coverage {
            start: Some(100),
            sealed_through: 200,
            undecoded: false,
            range_undecoded: false,
        };
        let filter = parse_filter(&json!([covered()])).unwrap();
        assert_eq!(f.node.eligible(&filter, &cov).unwrap().len(), 1);
        let refused = |c: Coverage, f2: &Filter| f.node.eligible(f2, &c).err();
        assert_eq!(
            refused(
                Coverage {
                    undecoded: true,
                    ..cov
                },
                &filter
            ),
            Some("a log failed to decode")
        );
        assert_eq!(
            refused(Coverage { start: None, ..cov }, &filter),
            Some("no recorded start block")
        );
        assert_eq!(
            refused(
                Coverage {
                    sealed_through: 199,
                    ..cov
                },
                &filter
            ),
            Some("range past sealed history")
        );
        // The nest's recorded start is later than the contract's: the later one governs.
        assert_eq!(
            refused(
                Coverage {
                    start: Some(101),
                    ..cov
                },
                &filter
            ),
            Some("range before the nest's start")
        );
        let mut other = filter.clone();
        other.addresses = vec![parse_address(OTHER).unwrap()];
        assert_eq!(refused(cov, &other), Some("address not in the nest"));
        let mut unknown = filter.clone();
        unknown.topics[0] = Some(vec![parse_word(&who(1)).unwrap()]);
        assert_eq!(refused(cov, &unknown), Some("topic0 is not a stored event"));
    }

    #[tokio::test]
    async fn logs_are_rebuilt_exactly_or_not_at_all() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("abis")).unwrap();
        std::fs::write(dir.path().join("abis/staking.json"), ABI).unwrap();
        std::fs::write(
            dir.path().join("nuthatch.toml"),
            format!("[nest]\nname = \"t\"\nchain = \"mainnet\"\nchain_id = 1\nrpc_urls = []\nschema_version = 1\n\n[[contracts]]\nalias = \"staking\"\naddress = \"{STAKING}\"\nstart_block = 1\nabi = \"abis/staking.json\"\n"),
        )
        .unwrap();
        let config = crate::config::Config::load(dir.path()).unwrap();
        let registry = crate::registry::from_nest(dir.path(), &config).unwrap();
        // The staking event round-trips to the bytes of the log it came from.
        let (log, _) = raw_log(5, 0, 0xaa, Some(1));
        let row = registry.decode(&log).unwrap().unwrap();
        let d = registry
            .contract_decoders()
            .find(|d| d.table == row.table)
            .unwrap();
        let (topics, data) = d.encode_log(&row.params).unwrap();
        assert_eq!(
            topics
                .iter()
                .map(|t| format!("0x{}", hex::encode(t)))
                .collect::<Vec<_>>(),
            log.topics
        );
        assert_eq!(format!("0x{}", hex::encode(data)), log.data);
        // A value that does not belong to its column is refused.
        let mut wrong = row.params.clone();
        wrong[3].1 = crate::registry::Value::Bool(true);
        assert!(d.encode_log(&wrong).is_none());
        assert!(d.encode_log(&row.params[..2]).is_none());
        // An event with an array parameter is not rebuilt.
        let note = registry
            .contract_decoders()
            .find(|d| d.table.ends_with("note"))
            .unwrap();
        let params = vec![
            ("who".to_string(), crate::registry::Value::Address([1; 20])),
            ("memo".to_string(), crate::registry::Value::Str("hi".into())),
            (
                "tags".to_string(),
                crate::registry::Value::Json("[1]".into()),
            ),
        ];
        assert!(note.encode_log(&params).is_none());
    }

    #[test]
    fn quantities_are_lowercase_hex_without_leading_zeros() {
        assert_eq!(quantity(0), "0x0");
        assert_eq!(quantity(255), "0xff");
        assert_eq!(quantity(0x1_0000), "0x10000");
    }
}

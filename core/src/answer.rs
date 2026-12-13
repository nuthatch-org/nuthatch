//! RFC-0075 §7: the query routes' answers without a web framework. The node's router and a tab's
//! worker build each response here, so one request gets the same status and bytes from both.

use crate::entity_row::{Row, Scalar};
use crate::entity_view::Applied;
use crate::views::BalanceView;
use serde_json::value::RawValue;
use serde_json::{json, Value};

pub const CONTENT_TYPE: &str = "application/json";

/// The per-result Rust-side byte ceiling for the guarded `/sql` surface (64 MiB). Comfortably above
/// any legitimate 50k-row result, far below the per-cursor RAM budget - the backstop against a
/// wide-cell `SELECT` inflating the materialised buffer past the budget. Part of `collect`'s
/// contract whenever a row cap is given.
pub const SQL_MAX_RESULT_BYTES: usize = 64 * 1024 * 1024;

/// A cheap lower-bound byte estimate of a materialised cell - dominated by string payloads, which is
/// exactly the wide-cell attack vector. Numbers/bools/null count a small fixed cost.
pub fn value_bytes(v: &Value) -> usize {
    match v {
        Value::String(s) => s.len(),
        Value::Array(a) => 8 + a.iter().map(value_bytes).sum::<usize>(),
        Value::Object(o) => {
            8 + o
                .iter()
                .map(|(k, x)| k.len() + value_bytes(x))
                .sum::<usize>()
        }
        _ => 8,
    }
}

/// What an offchain read is reproducible by (RFC-0045 §6).
pub const SNAPSHOT_REPRODUCIBLE: &str = "snapshot";

/// A route's answer: a status and a JSON body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Answer {
    pub status: u16,
    pub body: Vec<u8>,
}

impl Answer {
    pub fn json(status: u16, body: &Value) -> Answer {
        Answer {
            status,
            body: serde_json::to_vec(body).expect("a Value serialises"),
        }
    }

    pub fn ok(body: &Value) -> Answer {
        Answer::json(200, body)
    }
}

/// The page size the listing routes take: 100 unless asked, never more than 1,000.
pub fn listing_limit(limit: Option<usize>) -> usize {
    limit.unwrap_or(100).min(1000)
}

/// SEC-11: an internal error's chain can name absolute paths, so the caller gets none of it.
pub fn internal_error(msg: &str) -> Answer {
    tracing::warn!("internal error serving request: {msg}");
    Answer::json(500, &json!({ "error": "internal error" }))
}

pub fn not_found(id: &str) -> Answer {
    Answer::json(404, &json!({ "error": "not found", "id": id }))
}

/// An entity id, `{block}-{log_index}`.
pub fn parse_id(id: &str) -> Option<(u64, u64)> {
    let (b, l) = id.split_once('-')?;
    Some((b.parse().ok()?, l.parse().ok()?))
}

/// `/entity/{id}` from a hot row's stored text.
pub fn entity_hot(raw: &str) -> Answer {
    match serde_json::from_str::<Value>(raw) {
        Ok(v) => Answer::ok(&v),
        Err(e) => internal_error(&format!("{e:#}")),
    }
}

/// `/entity/{id}` from the sealed segments, after a hot miss.
pub fn entity_sealed(id: &str, found: Option<Value>) -> Answer {
    match found {
        Some(v) => Answer::ok(&v),
        None => not_found(id),
    }
}

/// `/entities`: the newest hot rows, from their stored text.
pub fn entities(rows: anyhow::Result<Vec<String>>) -> Answer {
    let items = rows.and_then(|rows| {
        rows.iter()
            .map(|r| {
                serde_json::from_str::<Value>(r)
                    .map_err(|e| anyhow::anyhow!(e).context("unparseable hot row"))
            })
            .collect::<anyhow::Result<Vec<Value>>>()
    });
    match items {
        Ok(items) => Answer::ok(&json!({ "count": items.len(), "items": items })),
        Err(e) => internal_error(&format!("{e:#}")),
    }
}

/// `/balances`: `top` is the view's first `limit` holders. Balances are decimal strings, since a
/// JSON number cannot carry an i128 and an f64 reader would corrupt a large one.
pub fn balances(view: &BalanceView, top: Vec<(String, i128)>) -> Answer {
    let items: Vec<Value> = top
        .into_iter()
        .map(|(address, balance)| json!({ "address": address, "balance": balance.to_string() }))
        .collect();
    // COR-8 (#814): a transfer over 38 digits is dropped, both legs, and the count says so; zero is
    // reported rather than omitted, so its absence means an old build rather than a clean nest.
    Answer::ok(&json!({
        "holders": view.holders(),
        "count": items.len(),
        "items": items,
        "dropped_over_i128": view.dropped_over_i128(),
    }))
}

/// `/balance/{address}`.
pub fn balance(view: &BalanceView, address: &str) -> Answer {
    let address = address.to_ascii_lowercase();
    match view.balance(&address) {
        Some(b) => Answer::ok(&json!({
            "address": address,
            "balance": b.to_string(),
            "dropped_over_i128": view.dropped_over_i128(),
        })),
        None => Answer::json(404, &json!({ "error": "no balance", "address": address })),
    }
}

/// What `/derived` needs to know of one entity besides its lane.
pub struct EntityFacts<'a> {
    pub name: &'a str,
    pub unavailable: Option<&'a str>,
    pub fault: Option<String>,
    /// Whether it reads an offchain table, which makes its answers reproducible by snapshot only.
    pub reads_offchain: bool,
}

/// `v` labelled reproducible by snapshot where the entity reads an offchain table, and naming the
/// snapshots its rows were applied through (#1437). The label follows from what it reads, so it is
/// there before the first snapshot lands; both are absent, not null, for an entity that reads none.
pub fn with_offchain(mut v: Value, reads_offchain: bool, applied: &Applied) -> Value {
    if let Some(obj) = v.as_object_mut() {
        if reads_offchain {
            obj.insert("reproducibility".into(), json!(SNAPSHOT_REPRODUCIBLE));
        }
        if let Some(offchain) = applied.offchain_json() {
            obj.insert("offchain".into(), offchain);
        }
    }
    v
}

/// One entity in `/derived`'s index.
pub fn derived_index_item(e: &EntityFacts, rows: usize, applied: &Applied, head: u64) -> Value {
    with_offchain(
        json!({
            "name": e.name,
            "rows": rows,
            "incremental": true,
            "applied_through": applied.through,
            "current": applied.through >= head,
            "available": e.unavailable.is_none() && e.fault.is_none(),
        }),
        e.reads_offchain,
        applied,
    )
}

/// One entity in `/ready`'s `entities`, and whether it makes the nest unready. `progress` is when its
/// watermark last moved, and `wedged` is the caller's verdict on that.
pub fn entity_readiness(
    e: &EntityFacts,
    rows: usize,
    applied: &Applied,
    (head, progress, now): (u64, u64, u64),
    wedged: bool,
) -> (Value, bool) {
    let behind = applied.through < head;
    // Unavailable is unready too: an entity holding no answer must not be reachable behind a 200.
    let unready = e.fault.is_some() || wedged || e.unavailable.is_some();
    let item = with_offchain(
        json!({
            "name": e.name,
            "applied_through": applied.through,
            "current": !behind,
            "catching_up": behind && e.fault.is_none() && !wedged && e.unavailable.is_none(),
            "rows": rows,
            "faulted": e.fault.is_some(),
            "fault": e.fault,
            "wedged": wedged,
            "unavailable": e.unavailable,
            "seconds_since_progress": (progress != 0).then(|| now.saturating_sub(progress)),
        }),
        e.reads_offchain,
        applied,
    );
    (item, unready)
}

/// `/derived`.
pub fn derived_index(head: u64, items: Vec<Value>) -> Answer {
    Answer::ok(&json!({ "count": items.len(), "head": head, "entities": items }))
}

/// Why an entity cannot answer, decided once for the keyed and listing routes (RFC-0041 §5.1). A
/// faulted or unavailable one holds no answer: a 503. One catching up is served with `current: false`
/// and its own watermark, never the nest's head.
pub fn derived_refusal(e: &EntityFacts) -> Option<Answer> {
    if let Some(why) = e.unavailable {
        return Some(Answer::json(
            503,
            &json!({ "error": "entity unavailable", "entity": e.name, "reason": why }),
        ));
    }
    if let Some(why) = &e.fault {
        return Some(Answer::json(
            503,
            &json!({ "error": "entity faulted", "entity": e.name, "reason": why }),
        ));
    }
    None
}

pub fn no_such_entity(name: &str, known: &[&str]) -> Answer {
    Answer::json(
        404,
        &json!({ "error": "no such entity", "entity": name, "entities": known }),
    )
}

/// Which entity answered, how far it has folded, and that the answer came from maintained state.
pub fn derived_provenance(
    nid: Option<&str>,
    e: &EntityFacts,
    head: u64,
    applied: &Applied,
) -> Value {
    with_offchain(
        json!({
            "nid": nid,
            "entity": e.name,
            "incremental": true,
            "from_maintained_state": true,
            "applied_through": applied.through,
            "dataset_head": head,
            "current": applied.through >= head,
        }),
        e.reads_offchain,
        applied,
    )
}

/// `/derived/{entity}`: `rows` is the relation's size, `first` its first page.
pub fn derived_all(name: &str, rows: usize, first: &[(Row, Row)], provenance: Value) -> Answer {
    let items: Vec<Value> = first
        .iter()
        .map(|(k, v)| {
            json!({
                "key": k.0.iter().map(|c| c.to_string()).collect::<Vec<_>>(),
                "row": v.0.iter().map(|c| c.to_string()).collect::<Vec<_>>(),
            })
        })
        .collect();
    Answer::ok(&json!({
        "entity": name,
        "rows": rows,
        "returned": items.len(),
        "items": items,
        "provenance": provenance,
    }))
}

/// A `/derived/{entity}/{key}` path segment as the readings of each key part. A composite key's
/// parts are joined by the unit separator, which no address or decimal contains.
pub fn key_readings(key: &str) -> Vec<Vec<Scalar>> {
    key.split('\u{1f}').map(key_part_readings).collect()
}

/// The integer or bool a part spells, the text itself, and a `0x` text lowercased, as addresses and
/// hashes are stored (#2205). At most two per part.
fn key_part_readings(part: &str) -> Vec<Scalar> {
    let mut out = Vec::with_capacity(2);
    if let Ok(n) = part.parse::<i128>() {
        out.push(Scalar::Int(n));
    } else if let Ok(b) = part.parse::<bool>() {
        out.push(Scalar::Bool(b));
    }
    out.push(Scalar::Str(part.to_string()));
    let lower = part.to_ascii_lowercase();
    if lower.starts_with("0x") && lower != part {
        out.push(Scalar::Str(lower));
    }
    out
}

/// `/derived/{entity}/{key}`.
pub fn derived_key(name: &str, key: &str, found: Option<Row>, provenance: Value) -> Answer {
    match found {
        Some(row) => Answer::ok(&json!({
            "key": key,
            "row": row.0.iter().map(|c| c.to_string()).collect::<Vec<_>>(),
            "provenance": provenance,
        })),
        None => Answer::json(
            404,
            &json!({
                "error": "no such key",
                "entity": name,
                "key": key,
                "provenance": provenance,
            }),
        ),
    }
}

/// The body `POST /sql` and `POST /explain` take.
#[derive(Debug, serde::Deserialize)]
pub struct SqlRequest {
    pub q: String,
    /// The row cap for this request, clamped by the route; absent is the nest's cap.
    #[serde(default)]
    pub max_rows: Option<usize>,
    /// `arrow` for an Arrow IPC stream (RFC-0079), as `Accept` can ask; absent is JSON.
    #[serde(default)]
    pub format: Option<String>,
    /// Answer over the facts as they stood at this block (#2942).
    #[serde(default)]
    pub at_block: Option<u64>,
    /// Answer as of this time in unix seconds, placed as `/at` places it (#2942).
    #[serde(default)]
    pub at_time: Option<u64>,
}

/// A POST body as a [`SqlRequest`], or the 400 refusing it in the route's own envelope.
pub fn sql_request(body: &[u8], explain: bool) -> Result<SqlRequest, Answer> {
    serde_json::from_slice(body).map_err(|e| {
        let error = format!("the body must be {{\"q\": \"...\", \"max_rows\": n}}: {e}");
        let body = if explain {
            json!({ "valid": false, "error": error })
        } else {
            json!({ "error": error })
        };
        Answer::json(400, &body)
    })
}

pub fn sql_too_long(len: usize, max: usize) -> Answer {
    Answer::json(
        400,
        &json!({ "error": format!("query too long: {len} bytes (max {max})") }),
    )
}

pub fn explain_too_long() -> Answer {
    Answer::json(400, &json!({ "valid": false, "error": "query too long" }))
}

/// An answer's facts besides its rows, for `/sql`'s envelope.
pub struct SqlFacts<'a> {
    pub count: usize,
    pub truncated: bool,
    pub degraded_tables: &'a std::collections::BTreeSet<String>,
    pub tip_unavailable: bool,
    pub columns: &'a [String],
    pub cached: bool,
    pub as_of: Option<u64>,
    pub sealed_through: u64,
    /// The first block this nest covers, from its recorded start; null where the store has no record.
    pub first_indexed: Option<u64>,
    /// Whether that start is the contracts' deployment; null for a store that predates the record.
    pub history_from_deployment: Option<bool>,
    pub registry_hash: Option<&'a str>,
    pub nid: Option<&'a str>,
    /// The maintained relations that answered, or null where that is not known.
    pub entities: Value,
    /// Whether the answer read offchain data, directly or through an entity.
    pub reproducible_by_snapshot: bool,
    /// The offchain snapshots it read, where it read any.
    pub offchain: Option<Value>,
    /// The label set it read, where it read `labels` (#2961).
    pub labels: Option<&'a str>,
    /// [`crate::seal::read_set_hash`] of what it read, where it was asked as of a block (#2944).
    pub segments: Option<&'a str>,
}

/// One maintained relation in `/sql`'s `provenance.entities`: `through` is the watermark captured with
/// the rows (#932), not a fresh read.
pub fn sql_entity_item(e: &EntityFacts, through: u64, head: u64, applied: &Applied) -> Value {
    with_offchain(
        json!({
            "entity": e.name,
            "incremental": true,
            "applied_through": through,
            "current": through >= head,
        }),
        e.reads_offchain,
        applied,
    )
}

/// `/sql`'s envelope with `rows` in place; [`sql_bytes`] writes serialized rows into it instead.
pub fn sql_envelope(f: &SqlFacts, rows: Value) -> Value {
    let mut response = json!({
        "count": f.count,
        "truncated": f.truncated,
        // Cold data was incomplete (#435): a listed segment could not be read and its table was
        // reduced. Table names only; segment paths never reach this untrusted surface.
        "degraded": !f.degraded_tables.is_empty(),
        "degraded_tables": f.degraded_tables,
        // The hot-tip scan itself failed (#472), which is a different cause from a cold reduction.
        "tip_unavailable": f.tip_unavailable,
        // The query's column order (#1609), which the row objects do not keep.
        "columns": f.columns,
        "rows": rows,
        "cached": f.cached,
        "provenance": {
            "as_of": f.as_of,
            "sealed_through": f.sealed_through,
            "first_indexed": f.first_indexed,
            "history_from_deployment": f.history_from_deployment,
            "source": if f.tip_unavailable { "sealed" } else { "hot+sealed" },
            "registry_hash": f.registry_hash,
            "nid": f.nid,
            "entities": f.entities,
        },
    });
    if let Some(provenance) = response["provenance"].as_object_mut() {
        if f.reproducible_by_snapshot {
            provenance.insert("reproducibility".into(), json!(SNAPSHOT_REPRODUCIBLE));
        }
        if let Some(read) = &f.offchain {
            provenance.insert("offchain".into(), read.clone());
        }
        if let Some(labels) = f.labels {
            provenance.insert("labels_sha256".into(), json!(labels));
        }
        if let Some(segments) = f.segments {
            provenance.insert("segments_sha256".into(), json!(segments));
        }
    }
    response
}

struct WithRows<'a>(&'a Value, &'a RawValue);

impl serde::Serialize for WithRows<'_> {
    fn serialize<S: serde::Serializer>(&self, ser: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let Some(fields) = self.0.as_object() else {
            return self.0.serialize(ser);
        };
        let mut map = ser.serialize_map(Some(fields.len()))?;
        for (k, v) in fields {
            if k == "rows" {
                map.serialize_entry(k, self.1)?;
            } else {
                map.serialize_entry(k, v)?;
            }
        }
        map.end()
    }
}

/// An envelope's bytes, with `rows` taken from `serialized` where the rows are already JSON text.
pub fn sql_bytes(envelope: &Value, serialized: Option<&RawValue>) -> serde_json::Result<Vec<u8>> {
    match serialized {
        None => serde_json::to_vec(envelope),
        Some(rows) => serde_json::to_vec(&WithRows(envelope, rows)),
    }
}

pub fn explain_valid(tip_unavailable: bool) -> Answer {
    Answer::ok(&json!({
        "valid": true,
        "note": crate::sql_errors::Surface::Http.explain_note(),
        "tip_unavailable": tip_unavailable,
    }))
}

pub fn explain_invalid(msg: &str) -> Answer {
    Answer::json(400, &json!({ "valid": false, "error": msg }))
}

/// How the cursor follows, as `/ready` reports it (RFC-0040 §4).
pub struct Freshness {
    pub mode: &'static str,
    pub poll_interval_secs: u64,
    pub poll_interval_source: &'static str,
}

/// [`Ready::first_block_indexed`]: the smaller of the hot store's first key's block and the earliest
/// sealed row-holding segment's `from_block`. Sealing moves old rows out of the hot store, so the hot
/// key alone is not the oldest once anything is sealed.
pub fn first_block_indexed(hot_first_key: Option<&str>, sealed_from: Option<u64>) -> Option<u64> {
    let hot = hot_first_key.and_then(block_of_entity_key);
    match (hot, sealed_from) {
        (Some(h), Some(s)) => Some(h.min(s)),
        (h, s) => h.or(s),
    }
}

/// The block an entity key names: keys are `{block:012}-{log_index:06}` (`store::entity_key`), so the
/// smallest key in the hot store is the oldest row's. `None` for a key not in that shape.
pub fn block_of_entity_key(key: &str) -> Option<u64> {
    let (block, _) = key.split_once('-')?;
    (block.len() == 12 && block.bytes().all(|b| b.is_ascii_digit()))
        .then(|| block.parse().ok())
        .flatten()
}

/// Everything `/ready` reports, gathered by whoever holds the cursor.
pub struct Ready {
    pub version: String,
    pub stalled: bool,
    pub wedged: bool,
    pub initial_failure: bool,
    pub cursorless: bool,
    pub tip: u64,
    pub last: u64,
    pub lag: u64,
    pub sealed: u64,
    /// Whether a row exists that a query can read: at least one row in the hot store, or a sealed
    /// segment whose catalogue entry counts more than zero rows. It is not `sealed > 0`: a seal can
    /// advance past blocks that held no event. It is a statement about stored rows, so it stays true
    /// once true, and a nest that already held data reports true on its first poll.
    pub has_rows: bool,
    /// The first block indexed: the smaller of the oldest hot row's block (the smallest entity key,
    /// `{block:012}-{log_index:06}`) and the `from_block` of the earliest sealed segment that holds a
    /// row. The catalogue records a segment's range, not its first row, so with sealed rows this is
    /// the start of the range the first row falls in; null before any row.
    pub first_block_indexed: Option<u64>,
    /// The first block this nest covers, from its recorded start (not its first row); null where the
    /// store has no record. A recent-window nest starts well after deployment.
    pub first_indexed: Option<u64>,
    /// Whether that start is the contracts' deployment; null for a store that predates the record,
    /// which a reader must not take for either answer.
    pub history_from_deployment: Option<bool>,
    pub freshness: Freshness,
    pub last_poll: u64,
    pub age: Option<u64>,
    pub now: u64,
    pub seal_direct_active: bool,
    pub seal_direct_origin: u64,
    pub seal_direct_completed: u64,
    pub seal_direct_fetched: u64,
    pub fetch_window: u64,
    pub seal_direct_target: u64,
    pub seal_direct_concurrency: Option<(u64, u64)>,
    pub ipfs_gave_up_documents: Option<u64>,
    pub ipfs_window_deadline: Option<u64>,
    pub seal_stalled: bool,
    pub tip_seal_stalled: bool,
    pub seal_faulted: bool,
    pub last_seal_progress: u64,
    pub entities: Value,
    pub entities_stalled: bool,
    /// `(file, view, error)` for each authored view that failed to define.
    pub views_failed: Vec<(String, String, String)>,
    pub folds: Option<Value>,
    pub undecoded: Value,
    pub seal_fault: Option<(u64, String)>,
    pub maintained: Option<Value>,
    /// Each webhook's delivered block, backlog and last error; absent where none is declared.
    pub webhooks: Option<Value>,
    /// What the integrity passes took from the nest since it started; absent while nothing.
    pub integrity: Option<Value>,
}

/// `/ready`: 503 while stalled.
pub fn ready(r: &Ready) -> Answer {
    // Null, not 0, where there is no tip or lag yet: 0 reads as "exactly at tip" (#1020, #2342).
    let unpolled = r.cursorless || r.last_poll == 0;
    let mut body = json!({
        "version": r.version,
        "ready": !r.stalled,
        "stalled": r.stalled,
        "wedged": r.wedged,
        "initial_poll_failed": r.initial_failure,
        "tip": if unpolled { Value::Null } else { r.tip.into() },
        "last_block": r.last,
        "has_rows": r.has_rows,
        "first_block_indexed": r.first_block_indexed,
        "first_indexed": r.first_indexed,
        "history_from_deployment": r.history_from_deployment,
        "lag_blocks": if unpolled { Value::Null } else { r.lag.into() },
        "cursorless": r.cursorless,
        "freshness": {
            "mode": r.freshness.mode,
            "poll_interval_secs": r.freshness.poll_interval_secs,
            "poll_interval_source": r.freshness.poll_interval_source,
        },
        "sealed_through": r.sealed,
        // How far the seal trails the cursor (#1199): a fact, not a verdict, and null before
        // anything has sealed, since the whole history is not lag.
        "seal_lag_blocks": if r.cursorless || r.sealed == 0 {
            Value::Null
        } else {
            r.last.saturating_sub(r.sealed).into()
        },
        "last_poll_unixtime": r.last_poll,
        "seconds_since_poll": r.age,
        "seal_direct_active": r.seal_direct_active,
        "seal_direct_origin": r.seal_direct_origin,
        "seal_direct_completed": r.seal_direct_completed,
        // How far fetching has run ahead of what a restart resumes from (#1169).
        "seal_direct_fetched": r.seal_direct_fetched,
        // The cursor's current getLogs span (#1170).
        "fetch_window_blocks": r.fetch_window,
        "seal_direct_target": r.seal_direct_target,
        // One `--rpc` runs the pass a window at a time (#1399); null when no pass recorded it.
        "seal_direct_concurrency": r.seal_direct_concurrency.map(|(requested, effective)| json!({
            "requested": requested,
            "effective": effective,
            "capped_by": (effective < requested).then_some("single_rpc_endpoint"),
        })),
        // Documents given up on are absent from sealed history (#1410), listed at `/ipfs/gave-up`.
        "ipfs_gave_up_documents": r.ipfs_gave_up_documents,
        "seal_direct_ipfs_window_deadline_secs": if r.cursorless {
            Value::Null
        } else {
            r.ipfs_window_deadline.into()
        },
        "seal_direct_stalled": r.seal_stalled,
        "tip_seal_stalled": r.tip_seal_stalled,
        "seal_faulted": r.seal_faulted,
        "seconds_since_seal_progress": (r.last_seal_progress != 0)
            .then(|| r.now.saturating_sub(r.last_seal_progress)),
        "entities": r.entities,
        "entities_stalled": r.entities_stalled,
        // One broken view must not take a serving nest out of rotation (#1653).
        "views_failed": r.views_failed
            .iter()
            .map(|(file, view, error)| json!({ "file": file, "view": view, "error": error }))
            .collect::<Vec<_>>(),
    });
    if let Some(folds) = &r.folds {
        body["folds"] = folds.clone();
    }
    body["undecoded"] = r.undecoded.clone();
    if let Some((since, reason)) = &r.seal_fault {
        body["seal_fault"] = json!({ "reason": reason, "since_unixtime": since });
    }
    if let Some(maintained) = &r.maintained {
        body["maintained"] = maintained.clone();
    }
    if let Some(webhooks) = &r.webhooks {
        body["webhooks"] = webhooks.clone();
    }
    if let Some(integrity) = &r.integrity {
        body["integrity"] = integrity.clone();
    }
    Answer::json(if r.stalled { 503 } else { 200 }, &body)
}

/// Burrmill's encoder keeps DuckDB-era nuthatch's `Debug` text for dates and timestamps
/// (`Date32(20731)`, `Timestamp(Nanosecond, …)`), which no reader can use (#1852). The columns it
/// applies to are chosen by Arrow type, so a text column that happens to hold such a string is left be.
#[derive(Clone, Copy)]
pub enum Temporal {
    Date,
    Timestamp,
}

pub fn temporal_columns<'a>(
    fields: impl Iterator<Item = (&'a String, String)>,
) -> Vec<(String, Temporal)> {
    fields
        .filter_map(|(name, ty)| {
            let kind = if ty == "Date32" {
                Temporal::Date
            } else if ty.starts_with("Timestamp") {
                Temporal::Timestamp
            } else {
                return None;
            };
            Some((name.clone(), kind))
        })
        .collect()
}

pub fn rewrite_temporal(rows: &mut [Value], columns: &[(String, Temporal)]) {
    if columns.is_empty() {
        return;
    }
    for row in rows {
        let Some(obj) = row.as_object_mut() else {
            continue;
        };
        for (name, kind) in columns {
            let Some(Value::String(s)) = obj.get_mut(name) else {
                continue;
            };
            let civil = match kind {
                Temporal::Date => iso_date(s),
                Temporal::Timestamp => rfc3339(s),
            };
            if let Some(civil) = civil {
                *s = civil;
            }
        }
    }
}

/// `Date32(<days since 1970-01-01>)` as `YYYY-MM-DD`.
fn iso_date(debug: &str) -> Option<String> {
    let days: i64 = debug
        .strip_prefix("Date32(")?
        .strip_suffix(')')?
        .parse()
        .ok()?;
    let (y, m, d) = civil_from_days(days);
    Some(format!("{y:04}-{m:02}-{d:02}"))
}

/// `Timestamp(<unit>, <ticks since the epoch, UTC>)` as an RFC 3339 instant in UTC. Arrow stores a
/// zoned timestamp as UTC ticks too, so one rendering serves both.
fn rfc3339(debug: &str) -> Option<String> {
    let (unit, ticks) = debug
        .strip_prefix("Timestamp(")?
        .strip_suffix(')')?
        .split_once(", ")?;
    let ticks: i64 = ticks.parse().ok()?;
    let digits = match unit {
        "Second" => 0,
        "Millisecond" => 3,
        "Microsecond" => 6,
        "Nanosecond" => 9,
        _ => return None,
    };
    let per_sec = 10i64.pow(digits);
    let (secs, frac) = (ticks.div_euclid(per_sec), ticks.rem_euclid(per_sec));
    let (y, mo, d) = civil_from_days(secs.div_euclid(86_400));
    let rem = secs.rem_euclid(86_400);
    let mut out = format!(
        "{y:04}-{mo:02}-{d:02}T{:02}:{:02}:{:02}",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    );
    if frac != 0 {
        let f = format!("{frac:0width$}", width = digits as usize);
        out.push('.');
        out.push_str(f.trim_end_matches('0'));
    }
    out.push('Z');
    Some(out)
}

/// Days since 1970-01-01 as a proleptic Gregorian (year, month, day).
pub fn civil_from_days(days: i64) -> (i32, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097) as u32;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    (y as i32, m, d)
}

#[cfg(test)]
mod tests {
    #[test]
    fn first_block_indexed_is_the_older_of_sealed_and_hot() {
        use super::first_block_indexed as first;
        let hot = Some("000000000200-000001");
        // Sealed rows are older than the hot store's first key once anything is sealed.
        assert_eq!(first(hot, Some(100)), Some(100));
        assert_eq!(first(hot, None), Some(200));
        assert_eq!(first(None, Some(100)), Some(100));
        assert_eq!(first(None, None), None);
        assert_eq!(first(Some("000000000050-000001"), Some(100)), Some(50));
    }

    #[test]
    fn an_entity_key_names_its_block_and_anything_else_names_none() {
        use super::block_of_entity_key as block;
        assert_eq!(block("000000000007-000003"), Some(7));
        assert_eq!(block("000041000000-000000"), Some(41_000_000));
        for bad in [
            "",
            "7-3",
            "00000000000x-000001",
            "000000000007",
            "balances:0xab",
        ] {
            assert_eq!(block(bad), None, "{bad}");
        }
    }

    #[test]
    fn timestamps_render_at_every_unit_and_before_the_epoch() {
        use super::rfc3339;
        let cases = [
            ("Timestamp(Second, 1791203696)", "2026-10-05T12:34:56Z"),
            (
                "Timestamp(Millisecond, 1791203696007)",
                "2026-10-05T12:34:56.007Z",
            ),
            (
                "Timestamp(Microsecond, 1791203696250000)",
                "2026-10-05T12:34:56.25Z",
            ),
            (
                "Timestamp(Nanosecond, -1)",
                "1969-12-31T23:59:59.999999999Z",
            ),
            ("Timestamp(Second, 0)", "1970-01-01T00:00:00Z"),
        ];
        for (debug, want) in cases {
            assert_eq!(rfc3339(debug).as_deref(), Some(want), "{debug}");
        }
        assert_eq!(
            super::iso_date("Date32(-719162)").as_deref(),
            Some("0001-01-01")
        );
    }
}

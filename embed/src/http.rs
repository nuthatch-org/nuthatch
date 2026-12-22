//! RFC-0075 S5: the node's query routes answered in the tab. Each body is built by
//! `nuthatch_core::answer`, the module the node's router calls, over the tab's store, views,
//! entities and Burrmill, so one request gets the node's status and bytes.

use crate::cellar::Cellar;
use crate::derived::NestFiles;
use crate::query::{referenced_tables, TabQuery};
use crate::tab::{unix_now, TabNest};
use nuthatch_core::answer::{self, Answer};
use nuthatch_core::store::{HISTORY_FROM_DEPLOYMENT_KEY, SEALED_THROUGH_KEY, START_BLOCK_KEY};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::sync::atomic::Ordering::Relaxed;

// The node's, from `src/serve.rs` and `src/ipfs_resolve.rs`.
const SQL_MAX_QUERY_LEN: usize = 16 * 1024;
const SQL_MAX_ROWS: usize = 50_000;
const IPFS_WINDOW_DEADLINE_SECS: u64 = 300;
const IPFS_GAVE_UP_PREFIX: &str = "ipfs_gave_up:";

/// The nest a request is answered over, and what the page says of it.
pub struct Nest<'a> {
    pub nest: &'a TabNest,
    pub cellar: &'a std::sync::Arc<Cellar>,
    pub files: &'a NestFiles,
    pub nid: Option<&'a str>,
    pub version: &'a str,
    /// The page's poll interval, where it set one; the node's `--poll-interval`.
    pub poll_interval_secs: Option<u64>,
    /// The getLogs span the cursor asks for.
    pub log_window: u64,
    /// RFC-0081 S1: a hybrid open's predicates and unbound views, and the declared attachments.
    pub scope: Option<&'a Scope>,
}

/// What RFC-0081 S1 changes about a statement: a hybrid open's filters read as predicates over the
/// tables it hydrated, the dataset's views it does not bind, and other nests' answers attached.
#[derive(Default)]
pub struct Scope {
    pub predicates: std::collections::BTreeMap<String, String>,
    pub unbound_views: Vec<String>,
    pub attach: Vec<crate::attach::Declared>,
    /// RFC-0081 S3: the tables a narrowed nest's filters name, so an answer can say which tables it
    /// read that no filter covers.
    pub filtered: Option<BTreeSet<String>>,
}

/// The media type of an Arrow IPC stream, as the node answers it (RFC-0079).
pub const ARROW_STREAM: &str = "application/vnd.apache.arrow.stream";

/// An answer, and for an Arrow one the envelope the node sends in `x-nuthatch-answer`.
pub struct Reply {
    pub answer: Answer,
    pub arrow: Option<String>,
}

impl Reply {
    fn of(answer: Answer) -> Reply {
        Reply {
            answer,
            arrow: None,
        }
    }

    pub fn content_type(&self) -> &'static str {
        match self.arrow {
            Some(_) => ARROW_STREAM,
            None => content_type(&self.answer),
        }
    }
}

/// `method` and `target` (a path with its query) as the node's router would answer them; a path it
/// does not route is a 404 with no body, as axum gives one.
pub async fn answer(n: &Nest<'_>, method: &str, target: &str, body: &[u8]) -> Answer {
    reply(n, method, target, body).await.answer
}

/// As [`answer`], with an Arrow answer's envelope beside it.
pub async fn reply(n: &Nest<'_>, method: &str, target: &str, body: &[u8]) -> Reply {
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let params: Vec<(String, String)> = form_urlencoded::parse(query.as_bytes())
        .into_owned()
        .collect();
    let param = |k: &str| params.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone());
    let number = |k: &str| -> Result<Option<usize>, Answer> {
        param(k)
            .map(|v| v.parse().map_err(|e| rejected(&format!("{k}: {e}"))))
            .transpose()
    };
    let path = path
        .strip_suffix('/')
        .filter(|p| !p.is_empty())
        .unwrap_or(path);
    let segs: Vec<String> = path
        .trim_start_matches('/')
        .split('/')
        .map(|s| {
            percent_encoding::percent_decode_str(s)
                .decode_utf8_lossy()
                .into_owned()
        })
        .collect();
    let segs: Vec<&str> = segs.iter().map(String::as_str).collect();
    let store = &n.nest.store;
    let routed = async {
        Ok(Reply::of(match (method, segs.as_slice()) {
            ("GET", ["ready"]) => ready(n),
            ("GET", ["sql"]) | ("GET", ["explain"]) => {
                let q = param("q").ok_or_else(|| rejected("missing field `q`"))?;
                let max_rows = number("max_rows")?;
                let format = param("format");
                return Ok(route_sql(
                    n,
                    segs[0] == "explain",
                    answer::SqlRequest {
                        q,
                        max_rows,
                        format,
                        at_block: number("at_block")?.map(|v| v as u64),
                        at_time: number("at_time")?.map(|v| v as u64),
                    },
                    None,
                    false,
                )
                .await);
            }
            ("POST", ["sql"]) | ("POST", ["explain"]) => {
                let explain = segs[0] == "explain";
                let request = answer::sql_request(body, explain)?;
                // `attach` and `whole` ride beside the node's keys, which the node's parser ignores.
                let mut extra = serde_json::from_slice::<Value>(body).unwrap_or_default();
                let whole = extra.get("whole") == Some(&Value::Bool(true));
                let attach = extra.get_mut("attach").map(Value::take);
                return Ok(route_sql(n, explain, request, attach, whole).await);
            }
            ("GET", ["entity", id]) => entity(n, id).await,
            ("GET", ["entities"]) => {
                answer::entities(store.recent(answer::listing_limit(number("limit")?)))
            }
            ("GET", ["balances"]) => {
                let top = n.nest.balances.top(answer::listing_limit(number("limit")?));
                answer::balances(&n.nest.balances, top)
            }
            ("GET", ["balance", address]) => answer::balance(&n.nest.balances, address),
            ("GET", ["derived"]) => {
                let head = dataset_head(n);
                let items = n
                    .nest
                    .entities
                    .iter()
                    .map(|e| {
                        let (rows, applied) = e.lane().len_and_watermark();
                        answer::derived_index_item(&e.facts(), rows, &applied, head)
                    })
                    .collect();
                answer::derived_index(head, items)
            }
            ("GET", ["derived", name]) => derived(n, name, None, number("limit")?),
            ("GET", ["derived", name, key]) => derived(n, name, Some(key), None),
            _ => Answer {
                status: 404,
                body: Vec::new(),
            },
        }))
    };
    match routed.await {
        Ok(reply) => reply,
        Err(refused) => Reply::of(refused),
    }
}

/// axum's refusal of a query string its extractor cannot read: plain text, not JSON.
fn rejected(why: &str) -> Answer {
    Answer {
        status: 400,
        body: format!("Failed to deserialize query string: {why}").into_bytes(),
    }
}

/// The content type the node sends with `a`: JSON, except an extractor's plain-text refusal, and
/// none with an unrouted path's empty body.
pub fn content_type(a: &Answer) -> &'static str {
    if a.body.is_empty() {
        ""
    } else if !a.body.starts_with(b"{") {
        "text/plain; charset=utf-8"
    } else {
        answer::CONTENT_TYPE
    }
}

fn dataset_head(n: &Nest) -> u64 {
    n.nest.last_block().ok().flatten().unwrap_or(0)
}

fn sealed_through(n: &Nest) -> u64 {
    n.nest
        .store
        .get_meta(SEALED_THROUGH_KEY)
        .ok()
        .flatten()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

/// The first block this nest covers, from its recorded start; null where the store has no record.
fn first_indexed(n: &Nest) -> Option<u64> {
    n.nest
        .store
        .get_meta(START_BLOCK_KEY)
        .ok()
        .flatten()
        .and_then(|v| v.parse().ok())
}

/// Whether that start is the deployment; null for a store that predates the record.
fn history_from_deployment(n: &Nest) -> Option<bool> {
    match n
        .nest
        .store
        .get_meta(HISTORY_FROM_DEPLOYMENT_KEY)
        .ok()
        .flatten()
        .as_deref()
    {
        Some("true") => Some(true),
        Some("false") => Some(false),
        _ => None,
    }
}

fn derived(n: &Nest, name: &str, key: Option<&str>, limit: Option<usize>) -> Answer {
    let Some(entity) = n.nest.entities.iter().find(|e| e.facts().name == name) else {
        let known: Vec<&str> = n.nest.entities.iter().map(|e| e.facts().name).collect();
        return answer::no_such_entity(name, &known);
    };
    let facts = entity.facts();
    if let Some(refused) = answer::derived_refusal(&facts) {
        return refused;
    }
    let head = dataset_head(n);
    match key {
        Some(key) => {
            let (found, applied) = entity.lane().get_with_watermark(&answer::key_readings(key));
            let provenance = answer::derived_provenance(n.nid, &facts, head, &applied);
            answer::derived_key(name, key, found, provenance)
        }
        None => {
            let (rows, first, applied) = entity
                .lane()
                .head_rows_with_watermark(answer::listing_limit(limit));
            let provenance = answer::derived_provenance(n.nid, &facts, head, &applied);
            answer::derived_all(name, rows, &first, provenance)
        }
    }
}

async fn bind(n: &Nest<'_>) -> anyhow::Result<TabQuery> {
    TabQuery::bind(
        &n.nest.store,
        n.cellar,
        &n.nest.registry().schema(),
        &n.nest.entities,
        n.files,
        n.nest.budget,
        &n.nest.children_views(),
    )
    .await
}

/// An engine error with the node's hint appended (RFC-0016 §3). There are no paths to scrub.
fn engine_error(e: &burrmill::BurrmillError, sql: &str, n: &Nest) -> String {
    let raw = format!("{e}");
    match crate::sql_errors::enrich(&raw, sql, &n.nest.registry().schema()) {
        Some(hint) => format!("{raw}\n\nhint: {hint}"),
        None => raw,
    }
}

/// One `/sql` at a time: a statement yields at each batch, and without this a second could start
/// and hold its own `SQL_MAX_RESULT_BYTES` beside the first's.
static SQL_ONE_AT_A_TIME: futures::lock::Mutex<()> = futures::lock::Mutex::new(());

async fn route_sql(
    n: &Nest<'_>,
    explain: bool,
    q: answer::SqlRequest,
    attach: Option<Value>,
    whole: bool,
) -> Reply {
    let _one = SQL_ONE_AT_A_TIME.lock().await;
    if q.q.len() > SQL_MAX_QUERY_LEN {
        return Reply::of(if explain {
            answer::explain_too_long()
        } else {
            answer::sql_too_long(q.q.len(), SQL_MAX_QUERY_LEN)
        });
    }
    let refuse = |msg: String| {
        Reply::of(if explain {
            answer::explain_invalid(&msg)
        } else {
            Answer::json(400, &json!({ "error": msg }))
        })
    };
    // The node answers these from its hot store and window checkpoints, which the engine does not keep.
    if q.at_block.is_some() || q.at_time.is_some() {
        return refuse("at_block and at_time are answered by a node, not by the engine".into());
    }
    let referenced = match referenced_tables(&q.q, n.files) {
        Ok(tables) => tables,
        Err(e) => return refuse(engine_error(&e, &q.q, n)),
    };
    let scope = n.scope.unwrap_or(&NO_SCOPE);
    let unbound = (!scope.unbound_views.is_empty())
        .then(|| crate::attach::bare_tables(&q.q))
        .flatten()
        .unwrap_or_default();
    if let Some(view) = unbound.iter().find(|t| {
        scope
            .unbound_views
            .iter()
            .any(|v| v.eq_ignore_ascii_case(t))
    }) {
        return refuse(format!(
            "`{view}` is a view of the published dataset, and reads the whole of it: this nest \
             was opened `mirror+rpc`, holds the rows its filters select, and binds none of the \
             dataset's views"
        ));
    }
    let as_of = n.nest.last_block().ok().flatten();
    let attached = match attach {
        None => Vec::new(),
        Some(given) => match crate::attach::supplied(&scope.attach, &given, as_of) {
            Ok(t) => t,
            Err(why) => return refuse(why),
        },
    };
    match crate::attach::references(&q.q, &scope.attach) {
        Some(Err(why)) => return refuse(why),
        Some(Ok(named)) => {
            if let Some((a, t)) = named
                .iter()
                .find(|(a, t)| !attached.iter().any(|s| &s.attachment == a && &s.name == t))
            {
                return refuse(format!(
                    "`{a}.{t}` is attached at nh_open, and this statement supplies no answer for it"
                ));
            }
        }
        None => {}
    }
    let mut engine = match bind(n).await {
        Ok(engine) => engine,
        Err(e) => return Reply::of(answer::internal_error(&format!("{e:#}"))),
    };
    if whole && scope.predicates.is_empty() {
        return refuse(
            "`whole` reads a `mirror+rpc` nest's hydrated tables without its filters, and this \
             nest was not opened `mirror+rpc`"
                .into(),
        );
    }
    if !whole {
        if let Err(e) = engine.narrow(&scope.predicates) {
            return Reply::of(answer::internal_error(&format!("{e:#}")));
        }
    }
    if let Err(e) = engine.attach(&attached) {
        return refuse(format!("{e:#}"));
    }
    if explain {
        return match engine.plan(&q.q) {
            Ok(()) => Reply::of(answer::explain_valid(false)),
            Err(e) => refuse(engine_error(&e, &q.q, n)),
        };
    }
    let cap = q.max_rows.unwrap_or(SQL_MAX_ROWS).clamp(1, SQL_MAX_ROWS);
    let arrow = q.format.as_deref() == Some("arrow");
    let (rows, ipc, columns, count, truncated) = if arrow {
        match engine
            .collect_ipc(&q.q, cap, answer::SQL_MAX_RESULT_BYTES)
            .await
        {
            Ok((ipc, columns, count, truncated)) => (Vec::new(), ipc, columns, count, truncated),
            Err(e) => return refuse(engine_error(&e, &q.q, n)),
        }
    } else {
        match engine.collect(&q.q, cap).await {
            Ok((rows, columns, truncated)) => {
                let count = rows.len();
                (rows, Vec::new(), columns, count, truncated)
            }
            Err(e) => return refuse(engine_error(&e, &q.q, n)),
        }
    };
    let head = dataset_head(n);
    let used: Vec<Value> = n
        .nest
        .entities
        .iter()
        .filter(|e| referenced.contains(&e.name_lower()))
        .map(|e| {
            let (_, applied) = e.lane().len_and_watermark();
            answer::sql_entity_item(&e.facts(), applied.through, head, &applied)
        })
        .collect();
    let entities = if used.is_empty() {
        Value::Null
    } else {
        Value::Array(used)
    };
    let registry_hash = format!("0x{}", hex::encode(n.nest.registry().hash()));
    let mut envelope = answer::sql_envelope(
        &answer::SqlFacts {
            count,
            truncated,
            degraded_tables: &Default::default(),
            tip_unavailable: false,
            columns: &columns,
            cached: false,
            as_of,
            sealed_through: sealed_through(n),
            first_indexed: first_indexed(n),
            history_from_deployment: history_from_deployment(n),
            registry_hash: Some(&registry_hash),
            nid: n.nid,
            entities,
            reproducible_by_snapshot: false,
            offchain: None,
            labels: referenced
                .contains("labels")
                .then(|| crate::nest::labels_sha256(n.files))
                .flatten()
                .as_deref(),
            // `at_block` is refused above, and the pin is only ever made at a block.
            segments: None,
        },
        Value::Array(rows),
    );
    if let (Some(filtered), Some(p)) = (&scope.filtered, envelope["provenance"].as_object_mut()) {
        p.insert("narrowed".into(), narrowed(&q.q, n, filtered, whole));
    }
    if arrow {
        // As the node's: the envelope less its rows, which are the stream.
        if let Some(o) = envelope.as_object_mut() {
            o.remove("rows");
        }
        return Reply {
            answer: Answer {
                status: 200,
                body: ipc,
            },
            arrow: Some(envelope.to_string()),
        };
    }
    Reply::of(match answer::sql_bytes(&envelope, None) {
        Ok(body) => Answer { status: 200, body },
        Err(e) => Answer::json(
            500,
            &json!({ "error": format!("serializing an answer: {e}") }),
        ),
    })
}

/// RFC-0081 S3: what a narrowed nest's answer read. `read` is the nest's tables the statement
/// reaches, views and entities followed through to those tables and a qualified name counted as its
/// table (null where it does not parse here). `unfiltered` is those of them no filter covers, which
/// the nest holds none of (#2737).
fn narrowed(sql: &str, n: &Nest, filtered: &BTreeSet<String>, whole: bool) -> Value {
    let own: BTreeSet<String> = n
        .nest
        .registry()
        .schema()
        .into_iter()
        .map(|t| t.table.to_ascii_lowercase())
        .collect();
    let read = match referenced_tables(sql, n.files) {
        Ok(t) => Some(own.intersection(&t).cloned().collect()),
        Err(_) => None,
    };
    let unfiltered = read
        .as_ref()
        .map(|r: &BTreeSet<String>| r.difference(filtered).cloned().collect::<Vec<_>>());
    json!({ "filtered": filtered, "read": read, "unfiltered": unfiltered, "whole": whole })
}

static NO_SCOPE: Scope = Scope {
    predicates: std::collections::BTreeMap::new(),
    unbound_views: Vec::new(),
    attach: Vec::new(),
    filtered: None,
};

/// A hot hit, else the sealed segments: probe each table for the id, then read the row from the one
/// that has it, in the shape a single-table query gives, as the node's `read_sealed` does.
async fn entity(n: &Nest<'_>, id: &str) -> Answer {
    match n.nest.store.get_entity(id) {
        Ok(Some(raw)) => return answer::entity_hot(&raw),
        Ok(None) => {}
        Err(e) => return answer::internal_error(&format!("{e:#}")),
    }
    let Some((block, log_index)) = answer::parse_id(id) else {
        return answer::not_found(id);
    };
    let manifest = n.cellar.manifest();
    let probes = nuthatch_core::bind::sealed_probe(
        manifest.tables.keys().map(String::as_str),
        block,
        log_index,
    );
    if probes.is_empty() {
        return answer::not_found(id);
    }
    let engine = match bind(n).await {
        Ok(engine) => engine,
        Err(e) => return answer::internal_error(&format!("{e:#}")),
    };
    for probe in probes {
        let found = match engine.collect(&probe, 1).await {
            Ok((rows, _, _)) => rows,
            Err(e) => return answer::internal_error(&format!("{e}")),
        };
        if let Some(table) = found.first().and_then(|r| r["t"].as_str()) {
            let sql = nuthatch_core::bind::sealed_row(table, block, log_index);
            return match engine.collect(&sql, 1).await {
                Ok((rows, _, _)) => answer::entity_sealed(id, rows.into_iter().next()),
                Err(e) => answer::internal_error(&format!("{e}")),
            };
        }
    }
    answer::not_found(id)
}

fn ready(n: &Nest) -> Answer {
    let store = &n.nest.store;
    let cursor = &n.nest.cursor;
    let now = unix_now();
    let tip = cursor.tip.load(Relaxed);
    let last = dataset_head(n);
    let last_poll = cursor.last_poll.load(Relaxed);
    let head = last;
    let mut entities_stalled = false;
    let entities: Vec<Value> = n
        .nest
        .entities
        .iter()
        .map(|e| {
            let (rows, applied) = e.lane().len_and_watermark();
            // Folded inline in the window that carried them, so an entity cannot wedge behind the
            // cursor here.
            let (item, unready) = answer::entity_readiness(
                &e.facts(),
                rows,
                &applied,
                (head, e.lane().last_progress(), now),
                false,
            );
            entities_stalled |= unready;
            item
        })
        .collect();
    let (poll_interval_secs, source) = match n.poll_interval_secs {
        Some(secs) => (secs, "flag"),
        None => (0, "block_time"),
    };
    let undecoded = cursor
        .undecoded
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .summary();
    let hot_first = store
        .sample_entity_keys(1)
        .ok()
        .and_then(|k| k.into_iter().next());
    let sealed_first = n
        .cellar
        .manifest()
        .tables
        .values()
        .flatten()
        .filter(|seg| seg.rows > 0)
        .map(|seg| seg.from_block)
        .min();
    let has_rows = hot_first.is_some() || sealed_first.is_some();
    answer::ready(&answer::Ready {
        version: n.version.to_string(),
        stalled: entities_stalled,
        wedged: false,
        initial_failure: false,
        cursorless: false,
        tip,
        last,
        lag: tip.saturating_sub(last),
        sealed: sealed_through(n),
        has_rows,
        first_block_indexed: answer::first_block_indexed(hot_first.as_deref(), sealed_first),
        first_indexed: first_indexed(n),
        history_from_deployment: history_from_deployment(n),
        freshness: answer::Freshness {
            mode: "tip",
            poll_interval_secs,
            poll_interval_source: source,
        },
        last_poll,
        age: (last_poll != 0).then(|| now.saturating_sub(last_poll)),
        now,
        // A tab has no seal-direct pass: it seals from its store as the tip path does.
        seal_direct_active: false,
        seal_direct_origin: 0,
        seal_direct_completed: 0,
        seal_direct_fetched: 0,
        fetch_window: n.log_window,
        seal_direct_target: 0,
        seal_direct_concurrency: None,
        ipfs_gave_up_documents: store.count_meta_with_prefix(IPFS_GAVE_UP_PREFIX).ok(),
        ipfs_window_deadline: Some(IPFS_WINDOW_DEADLINE_SECS),
        seal_stalled: false,
        tip_seal_stalled: false,
        seal_faulted: false,
        last_seal_progress: cursor.last_seal_progress.load(Relaxed),
        entities: Value::Array(entities),
        entities_stalled,
        views_failed: Vec::new(),
        folds: None,
        undecoded,
        seal_fault: None,
        maintained: None,
        webhooks: None,
        integrity: None,
    })
}

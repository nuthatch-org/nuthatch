//! nuthatch - be your own indexer.
//!
//! The crate's modules are exposed as a library so a second front-end - such as a colocated reth
//! build (RFC-0003, not built) - could reuse the *same* indexing core (decode → hot store → seal →
//! IVM → serve) rather than fork it. The `nuthatch` binary (`main.rs`) is one such front-end, and
//! drives the pipeline through the `Source` trait.

// RFC-0075 S1: these live in `nuthatch-core` so a tab compiles the same code; re-exported at their
// old paths so nothing that names them changed.
pub use nuthatch_core::{
    drive, entity_circuit, entity_expr, entity_plan, entity_row, exposure, flags, labels, velocity,
    versioned, views,
};
// RFC-0077 S1: likewise, so an embedding builds entities and SQL hints from these, not copies.
pub use nuthatch_core::{entity_bind, entity_decl, entity_lower, sql_errors};

pub mod abi;
pub mod address_discovery;
pub mod address_history;
pub mod address_mev;
pub mod address_mode;
pub mod address_partitions;
pub mod address_proposers;
pub mod address_proxy;
pub mod address_residual;
pub mod address_token_meta;
pub mod address_validators;
pub mod admin_token;
pub mod alerts;
pub mod allowlist;
pub mod analytics;
pub mod analytics_budget;
#[cfg(feature = "graph")]
mod analytics_scalars;
pub mod audit;
pub mod audit_log;
pub mod bench;
pub mod blob;
pub mod calldata;
pub mod calls;
pub mod chain_verify;
pub mod chains;
pub mod check;
pub mod chunker;
pub mod cid;
pub mod cli;
pub mod cli_error;
pub mod config;
/// The control-plane HTTP API (RFC-0022 §3): declare what the fleet should run.
#[cfg(feature = "postgres-store")]
pub mod control_api;
/// The control plane for scaled mode (RFC-0022 §3): desired state and the worker registry.
#[cfg(feature = "postgres-store")]
pub mod controlplane;
pub mod cost;
pub mod count; // RFC-0054 hook
/// RFC-0046 S2: an optional, local-only x402 counter. The default binary does not compile this
/// module, which is the S0 deletion boundary rather than an assurance about it.
#[cfg(feature = "counter")]
pub mod counter;
pub mod crash;
pub mod detach;
/// `nuthatch diff --flow` (RFC-0071): the token flow of a transaction, block or range.
pub mod diff;
/// The address-history source of `nuthatch diff` (RFC-0071 §15 step 4).
pub mod diff_history;
pub mod distribution;
pub mod doctor;
pub(crate) mod engine;
pub(crate) mod engine_burrmill;
pub mod entities;
pub mod entity_offchain;
pub mod entity_view;
pub mod evidence;
pub mod factory;
pub mod fair_share;
pub mod feed;
pub mod feed_http;
pub mod feed_metrics;
pub mod feed_wire;
pub mod feedback;
mod first_query;
#[cfg(feature = "flight")]
pub mod flight;
/// RFC-0059 checkpointed folds, behind the off-by-default `folds` feature.
#[cfg(feature = "folds")]
pub mod folds;
pub mod freshness;
pub mod graft;
#[cfg(feature = "graph")]
pub mod graph_decimal;
#[cfg(feature = "graph")]
pub mod graph_history;
/// RFC-0053 S2: compile an accepted Graph query dialect to SQL over a nest (#1266).
#[cfg(feature = "graph")]
pub mod graph_query;
/// RFC-0053 S1: graph-node's generated schema, from an imported `schema.graphql` (#1265).
#[cfg(feature = "graph")]
pub mod graph_schema;
pub mod graph_validate;
pub mod health;
pub mod help;
pub mod host_names;
pub mod indexer;
pub mod inspect;
pub mod ipfs;
pub mod ipfs_resolve;
pub mod isolation;
pub mod launcher;
pub(crate) mod lease;
pub mod lifecycle;
pub mod limits;
pub mod lists;
pub mod maintained;
pub mod mcp;
pub mod metadata;
pub mod metrics;
pub mod migrate;
pub mod mount_jobs;
/// RFC-0080 §5.6: `[mounts.sync]`, what a client may ask of a mount's shapes.
pub mod mount_sync;
pub mod offchain;
pub mod pack;
/// The Postgres hot store (RFC-0022 slice 2). Feature-gated so the default build stays a single
/// binary with no database in its dependency tree.
#[cfg(feature = "postgres-store")]
pub mod pgstore;
pub mod port_emit;
pub mod port_report;
pub mod progress;
pub mod project;
pub mod prune;
pub mod publish;
pub mod range_story;
pub mod reader;
pub mod recipes;
/// The reconcile loop for scaled mode (RFC-0022 §2/§3): plan in, leases out.
#[cfg(feature = "postgres-store")]
pub mod reconcile;
pub mod registry;
pub mod remote_follow;
#[cfg(feature = "verifiable")]
pub mod repro;
pub mod requests;
pub mod rpc;
pub mod runtime;
/// Cursor placement for scaled mode (RFC-0022 §2) - pure decision logic, no I/O.
pub mod scheduler;
pub mod seal;
pub mod sealed_audit;
pub mod seed;
pub mod semantic;
pub mod serve;
/// RFC-0046 S3: drain and settle recorded authorisations, outside the nest.
#[cfg(feature = "counter")]
pub mod settle;
/// RFC-0080: value-term shapes and the rows they select.
#[cfg(feature = "sync-server")]
pub mod shape;
/// RFC-0080 S1: shape subscribers fed from a follower's applied deltas.
#[cfg(feature = "sync-server")]
pub mod shape_feed;
pub mod skill;
pub mod source;
pub(crate) mod spill;
pub mod sql_bounds;
pub mod sqlmemo;
pub mod store;
pub mod story;
pub mod subgraph_import;
pub mod tape;
pub mod tx_index;
#[cfg(feature = "watch")]
pub mod watch;
pub mod webhooks;
/// The writer-worker role for scaled mode (RFC-0022 §2): the reconcile loop, running.
#[cfg(feature = "postgres-store")]
pub mod worker;
pub(crate) mod xatu;

pub mod decode_receipt;

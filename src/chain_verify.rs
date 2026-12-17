//! The chain check (#3096): `nuthatch audit chain`, opt-in and run by hand, never by `dev`.
//!
//! The ingest path believes the logs `eth_getLogs` serves, and a history source (`--history-source
//! xatu`) believes its dataset. This re-reads each sealed block in a range from an RPC as the block
//! itself: its header must hash to the block's hash and follow the block before it, its
//! transactions and receipts must hash to the header's roots, and its receipts' logs must make the
//! header's logs bloom. The nest's sealed rows for the block must then be exactly the receipts' logs
//! as the nest's registry decodes them, from that block. So whatever wrote a sealed row, an RPC or
//! a dataset, a row that differs from the chain is named by block, log and field.
//!
//! The check proves the rows are what the block the endpoint calls canonical commits to; that the
//! endpoint's chain is the canonical one is a matter of which endpoint is asked, so `--rpc` takes
//! one the operator trusts, such as their own node. A difference is reported, never repaired:
//! sealed segments are immutable. It costs two requests per block: the block with its
//! transactions, and its receipts.

use crate::address_discovery::Rpc;
use crate::address_partitions::{
    nonstandard_tx_chain, op_stack, served_body, served_header, Body, Broken,
};
use crate::registry::{DecodedRow, TableSchema};
use crate::sealed_audit::{canonical, Auditor};
use alloy_primitives::{keccak256, Bloom, B256};
use anyhow::{Context, Result};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// Blocks whose sealed rows are read at once.
const CHUNK: u64 = 100;
/// Blocks asked of the RPC at once.
const IN_FLIGHT: usize = 8;
/// Problems a text report prints; `--json` carries them all.
const PRINTED: usize = 50;

/// One way a block, or the nest's rows for it, differs from what the chain commits to.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Problem {
    pub block: u64,
    /// The header field the difference breaks: `hash`, `parent_hash`, `transactions_root`,
    /// `receipts_root`, `logs_bloom`, `block_hash` (the rows came from another block) or `logs`.
    pub field: String,
    pub detail: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Report {
    pub from: u64,
    pub to: u64,
    pub blocks: u64,
    /// Sealed rows compared with the receipts' logs.
    pub rows: usize,
    /// Blocks before Byzantium whose receipts the endpoint served without the post-state root, so
    /// they could not be hashed to the receipts root. Their logs were still compared. Not problems.
    pub receipts_unverified: u64,
    pub problems: Vec<Problem>,
}

/// A block as the RPC served it: checked against its own commitments, or the commitment it broke.
enum Served {
    Checked {
        header: alloy_consensus::Header,
        hash: B256,
        body: Body,
    },
    /// The header does not hash to the hash the RPC gave, so nothing it commits to can be believed.
    BadHeader(Problem),
    /// The header holds, and the body does not.
    BadBody {
        header: alloy_consensus::Header,
        hash: B256,
        problem: Problem,
    },
}

async fn serve(rpc: &impl Rpc, chain_id: u64, b: u64) -> Result<Served> {
    let v = rpc
        .call("eth_getBlockByNumber", json!([format!("0x{b:x}"), true]))
        .await
        .with_context(|| format!("block {b}"))?;
    let broke = |e: anyhow::Error| -> Result<Problem> {
        let broken = e.downcast::<Broken>()?;
        Ok(Problem {
            block: b,
            field: broken.commitment.field().into(),
            detail: broken.to_string(),
        })
    };
    let (header, hash) = match served_header(&v, b) {
        Ok(h) => h,
        Err(e) => return Ok(Served::BadHeader(broke(e)?)),
    };
    Ok(match served_body(rpc, chain_id, &header, hash, &v).await {
        Ok(body) => Served::Checked { header, hash, body },
        Err(e) => Served::BadBody {
            header,
            hash,
            problem: broke(e)?,
        },
    })
}

/// A transaction's hash from its own bytes, which the transactions root commits to, rather than the
/// `hash` the RPC served beside them. Its network encoding wraps a typed transaction's EIP-2718
/// bytes in an RLP string; a legacy transaction's encoding is its EIP-2718 bytes.
fn tx_hash(tx: &alloy_consensus::TxEnvelope) -> B256 {
    use alloy_rlp::Encodable;
    let mut raw = Vec::new();
    tx.encode(&mut raw);
    let mut payload = raw.as_slice();
    match alloy_rlp::Header::decode(&mut payload) {
        Ok(h) if !h.list => keccak256(payload),
        _ => keccak256(&raw),
    }
}

/// The receipts' logs the nest's registry decodes, by log index, as [`canonical`] writes them.
fn decoded_logs(auditor: &Auditor, b: u64, hash: B256, body: &Body) -> BTreeMap<u64, String> {
    let mut out = BTreeMap::new();
    let mut index = 0u64;
    let hashed = body.txs.iter().map(tx_hash);
    let synced = body.state_sync.iter().map(|(h, _)| *h);
    let receipts = body
        .receipts
        .iter()
        .chain(body.state_sync.iter().map(|(_, r)| r));
    for (tx_hash, receipt) in hashed.chain(synced).zip(receipts) {
        for log in receipt.logs() {
            let log = crate::rpc::Log {
                address: format!("{:#x}", log.address),
                topics: log.topics().iter().map(|t| format!("{t:#x}")).collect(),
                data: format!("0x{}", hex::encode(&log.data.data)),
                block_number: b,
                block_hash: format!("{hash:#x}"),
                tx_hash: format!("{tx_hash:#x}"),
                log_index: index,
                tx_index: None,
            };
            index += 1;
            // `decode` matches the nest's contract decoders only, as the indexer's own decode does.
            // Only rows of the audited tables, so a row kind the sealed side is not read for can
            // never show as a receipt log "no sealed row holds".
            if let Ok(Some(row)) = auditor.registry.decode(&log) {
                if auditor.schema.iter().any(|t| t.table == row.table) {
                    out.insert(row.log_index, row_text(&row));
                }
            }
        }
    }
    out
}

/// A row as both sides compare it: the block hash is checked on its own, and the timestamp comes
/// from the header rather than the log.
fn row_text(row: &DecodedRow) -> String {
    let mut row = row.clone();
    row.block_hash.clear();
    canonical(&row)
}

/// The audited tables' sealed rows in `from..=to`, by block.
fn sealed_rows(
    dir: &Path,
    schema: &[TableSchema],
    from: u64,
    to: u64,
) -> Result<BTreeMap<u64, Vec<DecodedRow>>> {
    let _lease = crate::seal::read_lease(dir);
    let manifest = crate::seal::load_manifest(dir)?;
    let mut out: BTreeMap<u64, Vec<DecodedRow>> = BTreeMap::new();
    let want = |b: u64| b >= from && b <= to;
    for table in schema {
        let Some(segments) = manifest.tables.get(&table.table) else {
            continue;
        };
        for segment in segments
            .iter()
            .filter(|s| s.from_block <= to && s.to_block >= from)
        {
            crate::seal::visit_segment_rows(dir, segment, table, Some(&want), &mut |row| {
                out.entry(row.block_number).or_default().push(row);
                Ok(())
            })?;
        }
    }
    Ok(out)
}

/// Compare block `b` as the chain has it with the nest's rows for it.
fn compare(
    auditor: &Auditor,
    b: u64,
    served: Served,
    stored: Vec<DecodedRow>,
    parent: &mut Option<B256>,
    problems: &mut Vec<Problem>,
) {
    let (header, hash, body) = match served {
        Served::BadHeader(p) => {
            *parent = None;
            problems.push(p);
            return;
        }
        Served::BadBody {
            header,
            hash,
            problem: p,
        } => {
            problems.push(p);
            (header, hash, None)
        }
        Served::Checked { header, hash, body } => (header, hash, Some(body)),
    };
    let mut problem = |field: &str, detail| {
        problems.push(Problem {
            block: b,
            field: field.into(),
            detail,
        })
    };
    if let Some(p) = parent.filter(|p| *p != header.parent_hash) {
        problem(
            "parent_hash",
            format!(
                "block {b}'s parent is {:#x}, and block {} is {p:#x}",
                header.parent_hash,
                b - 1
            ),
        );
    }
    *parent = Some(hash);
    let ours = format!("{hash:#x}");
    // Hex is compared without regard to case: a writer's casing is not a difference of block.
    let other = |r: &&DecodedRow| !r.block_hash.eq_ignore_ascii_case(&ours);
    let elsewhere = stored.iter().filter(other).count();
    if elsewhere > 0 {
        let theirs = stored.iter().find(other).unwrap();
        problem(
            "block_hash",
            format!(
                "{elsewhere} sealed row(s) came from block {}, and the chain's block {b} is {ours}: \
                 the endpoint does not serve that block at height {b}",
                theirs.block_hash
            ),
        );
    }
    // Rows from a body that does not hash to its header cannot be told apart from the truth.
    let Some(body) = body else { return };
    let mut bloom = Bloom::default();
    let synced = body.state_sync.iter().map(|(_, r)| r);
    for log in body.receipts.iter().chain(synced).flat_map(|r| r.logs()) {
        bloom.accrue_log(log);
    }
    if bloom != header.logs_bloom {
        problem(
            "logs_bloom",
            format!("block {b}'s receipts' logs do not make its logs bloom"),
        );
    }
    let mut chain = decoded_logs(auditor, b, hash, &body);
    for row in &stored {
        let i = row.log_index;
        let text = row_text(row);
        match chain.remove(&i) {
            Some(want) if want == text => {}
            Some(want) => problem(
                "logs",
                format!("block {b} log {i}: sealed {text}, the receipt has {want}"),
            ),
            None => problem(
                "logs",
                format!("block {b} log {i}: sealed {text}, and no receipt has it"),
            ),
        }
    }
    for (i, want) in chain {
        problem(
            "logs",
            format!("block {b} log {i}: the receipt has {want}, and no sealed row holds it"),
        );
    }
}

/// Check every block in `from..=to` against `rpc`, in order.
pub async fn verify_range(
    dir: &Path,
    auditor: &Auditor,
    rpc: &impl Rpc,
    from: u64,
    to: u64,
) -> Result<Report> {
    let mut report = Report {
        from,
        to,
        blocks: 0,
        rows: 0,
        receipts_unverified: 0,
        problems: Vec::new(),
    };
    let mut parent = None;
    let mut at = from;
    while at <= to {
        let end = at.saturating_add(CHUNK - 1).min(to);
        let read = {
            let (dir, schema) = (dir.to_path_buf(), auditor.schema.clone());
            move || sealed_rows(&dir, &schema, at, end)
        };
        let mut stored = tokio::task::spawn_blocking(read)
            .await
            .context("the sealed read panicked")??;
        let mut served = futures::stream::iter(at..=end)
            .map(|b| serve(rpc, auditor.chain_id, b))
            .buffered(IN_FLIGHT);
        for b in at..=end {
            let block = served.next().await.expect("one answer per block")?;
            let rows = stored.remove(&b).unwrap_or_default();
            report.rows += rows.len();
            report.blocks += 1;
            if matches!(&block, Served::Checked { body, .. } if body.receipts_unverified) {
                report.receipts_unverified += 1;
            }
            compare(auditor, b, block, rows, &mut parent, &mut report.problems);
        }
        let Some(next) = end.checked_add(1) else {
            break;
        };
        at = next;
    }
    Ok(report)
}

/// Refuse chains whose transactions this audit cannot hash to their root.
fn supported(chain_id: u64) -> Result<()> {
    anyhow::ensure!(
        !op_stack(chain_id),
        "audit chain does not support OP-stack chains (chain {chain_id}) yet: their blocks hold \
         deposit transactions (type 0x7e), which the transactions root cannot be rebuilt from here"
    );
    if let Some((name, ty)) = nonstandard_tx_chain(chain_id) {
        anyhow::bail!(
            "audit chain does not support {name} (chain {chain_id}): its blocks hold transactions \
             of a type Ethereum does not have (such as {ty}), which the transactions root cannot \
             be rebuilt from here"
        );
    }
    Ok(())
}

// A chain-specific manifest binds the report to the registry actually used by the auditor.
// A compliance pack also describes alert sinks, whose URLs need not be shared with an auditor.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ChainManifest {
    format: String,
    tool_version: String,
    created_unix: u64,
    name: String,
    chain_id: u64,
    registry_hash: String,
    endpoints: Vec<String>,
    report: Report,
}

const FORMAT: &str = "nuthatch-chain-audit-v1";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Bundle {
    manifest: ChainManifest,
    signature: crate::pack::Signature,
}

impl Bundle {
    fn sign(
        key: &ed25519_dalek::SigningKey,
        name: String,
        auditor: &Auditor,
        endpoints: Vec<String>,
        report: Report,
    ) -> Result<Self> {
        let manifest = ChainManifest {
            format: FORMAT.into(),
            tool_version: env!("CARGO_PKG_VERSION").into(),
            created_unix: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_secs(),
            name,
            chain_id: auditor.chain_id,
            registry_hash: hex::encode(auditor.registry.hash()),
            endpoints,
            report,
        };
        let signature = crate::pack::sign(&manifest, key)?;
        Ok(Self {
            manifest,
            signature,
        })
    }

    fn write(&self, path: &Path) -> Result<()> {
        let bytes = serde_json::to_vec_pretty(self)?;
        let mut file = std::fs::File::create_new(path)
            .with_context(|| format!("cannot create audit bundle {}", path.display()))?;
        std::io::Write::write_all(&mut file, &bytes)?;
        Ok(())
    }

    fn check(&self, trusted: &ed25519_dalek::VerifyingKey) -> Result<()> {
        anyhow::ensure!(
            self.manifest.format == FORMAT,
            "unsupported chain audit format"
        );
        anyhow::ensure!(
            self.signature.pubkey == hex::encode(trusted.to_bytes())
                && crate::pack::check_signature(&self.manifest, &self.signature, trusted)?,
            "chain audit signature does not verify against the trusted key"
        );
        let r = &self.manifest.report;
        anyhow::ensure!(
            r.to.checked_sub(r.from).and_then(|n| n.checked_add(1)) == Some(r.blocks),
            "inconsistent signed block range"
        );
        anyhow::ensure!(
            r.problems.is_empty(),
            "signed audit found {} difference(s), first at block {} ({})",
            r.problems.len(),
            r.problems[0].block,
            r.problems[0].field
        );
        anyhow::ensure!(
            r.receipts_unverified == 0,
            "signed audit left {} receipts root(s) unverified",
            r.receipts_unverified
        );
        Ok(())
    }
}

pub(crate) fn verify_bundle(path: &Path, pubkey: &str) -> Result<()> {
    let bundle: Bundle = serde_json::from_slice(&std::fs::read(path)?)?;
    bundle.check(&crate::pack::parse_pubkey(pubkey)?)?;
    let m = bundle.manifest;
    println!(
        "signed chain audit clean: chain {}, blocks {}..={}, {} sealed row(s), nuthatch {}",
        m.chain_id, m.report.from, m.report.to, m.report.rows, m.tool_version
    );
    Ok(())
}

/// `nuthatch audit chain`.
pub async fn run_cli(args: crate::cli::AuditChainArgs) -> Result<()> {
    let dir = PathBuf::from(&args.dir);
    let config = crate::config::Config::load(&dir)?;
    supported(config.nest.chain_id)?;
    let auditor = Auditor::new(&dir, &config)?;
    let signer = args
        .key
        .as_deref()
        .map(crate::pack::load_signing_key)
        .transpose()?;
    let urls = match &args.rpc {
        Some(url) => vec![url.clone()],
        None => config.nest.rpc_urls.clone(),
    };
    anyhow::ensure!(
        !urls.is_empty(),
        "this nest names no RPC endpoint; pass --rpc <URL>"
    );
    let endpoints: Vec<String> = urls.iter().map(|u| crate::rpc::redact_url(u)).collect();
    let rpc = crate::rpc::RpcClient::new(urls)?;
    rpc.verify_chain_ids(config.nest.chain_id).await?;
    let watermark = crate::sealed_audit::watermark(&dir);
    if watermark.is_none() {
        // stderr: `--json` owns stdout.
        eprintln!("the hot store is in use or absent; checking up to the furthest sealed segment");
    }
    crate::sealed_audit::check_sealed(&dir, &auditor, watermark, args.from, args.to)?;
    let report = verify_range(&dir, &auditor, &rpc, args.from, args.to).await?;
    let report = if let (Some(path), Some(key)) = (&args.bundle, signer) {
        let bundle = Bundle::sign(
            &key,
            config.nest.name.clone(),
            &auditor,
            endpoints.clone(),
            report,
        )?;
        bundle.write(path)?;
        bundle.manifest.report
    } else {
        report
    };
    if args.json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        for p in report.problems.iter().take(PRINTED) {
            println!("  {} {}: {}", p.block, p.field, p.detail);
        }
        if report.problems.len() > PRINTED {
            println!(
                "  ... and {} more (--json lists them all)",
                report.problems.len() - PRINTED
            );
        }
        if report.receipts_unverified > 0 {
            println!(
                "  note: {} block(s) before Byzantium: this endpoint does not serve their \
                 receipts' post-state roots, so the receipts root could not be checked; their \
                 logs were still compared with the receipts and the header's logs bloom",
                report.receipts_unverified
            );
        }
        println!(
            "chain check {}: blocks {}..={}, {} block(s), {} sealed row(s), {} JSON-RPC request(s) \
             to {}",
            if report.problems.is_empty() {
                "clean"
            } else {
                "FAILED"
            },
            report.from,
            report.to,
            report.blocks,
            report.rows,
            rpc.request_count(),
            endpoints.join(", ")
        );
    }
    anyhow::ensure!(
        report.problems.is_empty(),
        "{} difference(s) between the sealed rows and the chain; sealed data is unchanged",
        report.problems.len()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::address_partitions::{eip2718_bytes, tests::Fake};
    use alloy_consensus::{proofs, Header, Signed, TxEip1559, TxEnvelope};
    use alloy_primitives::{Address, Log, Signature, TxKind};
    use serde_json::Value;

    const USDC: &str = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48";

    fn word(n: u64) -> String {
        format!("0x{n:064x}")
    }

    /// One block as an RPC serves it.
    #[derive(Clone)]
    struct Made {
        hash: B256,
        block: Value,
        receipts: Value,
        tx_hashes: Vec<B256>,
        /// Raw transactions by hash, for `eth_getRawTransactionByHash`.
        raw: Vec<(B256, Vec<u8>)>,
    }

    /// Block `n` after `parent`, one EIP-1559 transaction per log in `logs`, its header committing
    /// to all of it (to an empty logs bloom instead when `bloom` is false).
    fn make(n: u64, parent: B256, logs: &[Log], timestamp: u64, bloom: bool) -> Made {
        let (mut envs, mut txs, mut receipts, mut tx_hashes) = (vec![], vec![], vec![], vec![]);
        let mut all = Bloom::default();
        for (i, log) in logs.iter().enumerate() {
            let tx = TxEip1559 {
                chain_id: 1,
                nonce: n * 100 + i as u64,
                gas_limit: 50_000,
                max_fee_per_gas: 10,
                max_priority_fee_per_gas: 1,
                to: TxKind::Call(Address::repeat_byte(0xa0)),
                ..Default::default()
            };
            let signed = Signed::new_unhashed(tx, Signature::test_signature());
            let hash = *signed.hash();
            let env = TxEnvelope::Eip1559(signed);
            let from = Address::repeat_byte(0x11);
            txs.push(
                serde_json::to_value(alloy_rpc_types_eth::Transaction {
                    inner: alloy_consensus::transaction::Recovered::new_unchecked(
                        env.clone(),
                        from,
                    ),
                    block_hash: None,
                    block_number: Some(n),
                    transaction_index: Some(i as u64),
                    effective_gas_price: Some(8),
                    block_timestamp: None,
                })
                .unwrap(),
            );
            let mut one = Bloom::default();
            one.accrue_log(log);
            all.accrue_log(log);
            receipts.push(json!({"type": "0x2", "status": "0x1",
                "cumulativeGasUsed": format!("0x{:x}", 30_000 * (i + 1)),
                "logs": [{"address": format!("{:#x}", log.address), "topics": log.topics(),
                    "data": format!("0x{}", hex::encode(&log.data.data)),
                    "blockNumber": format!("0x{n:x}"), "transactionHash": hash,
                    "transactionIndex": format!("0x{i:x}"), "logIndex": format!("0x{i:x}"),
                    "removed": false}],
                "logsBloom": one, "transactionHash": hash,
                "transactionIndex": format!("0x{i:x}"), "blockNumber": format!("0x{n:x}"),
                "gasUsed": "0x7530", "effectiveGasPrice": "0x8", "from": from,
                "to": Address::repeat_byte(0xa0), "contractAddress": null}));
            envs.push(env);
            tx_hashes.push(hash);
        }
        let primitive: Vec<_> = receipts
            .iter()
            .map(|r| {
                serde_json::from_value::<alloy_rpc_types_eth::TransactionReceipt>(r.clone())
                    .unwrap()
                    .into_primitives_receipt()
                    .inner
            })
            .collect();
        let header = Header {
            parent_hash: parent,
            number: n,
            timestamp,
            base_fee_per_gas: Some(7),
            transactions_root: proofs::calculate_transaction_root(&envs),
            receipts_root: proofs::calculate_receipt_root(&primitive),
            logs_bloom: if bloom { all } else { Bloom::default() },
            ..Header::default()
        };
        let hash = header.hash_slow();
        let mut block = serde_json::to_value(&header).unwrap();
        block["hash"] = json!(hash);
        block["transactions"] = json!(txs);
        block["uncles"] = json!([]);
        Made {
            hash,
            block,
            receipts: json!(receipts),
            tx_hashes,
            raw: vec![],
        }
    }

    fn transfer(auditor: &Auditor, amount: u64) -> Log {
        Log::new_unchecked(
            USDC.parse().unwrap(),
            vec![
                auditor.schema[0].topic0.parse().unwrap(),
                word(1).parse().unwrap(),
                word(2).parse().unwrap(),
            ],
            word(amount).parse::<B256>().unwrap().0.to_vec().into(),
        )
    }

    /// Blocks 1..=3, block 2 holding one transfer of 5.
    fn chain(auditor: &Auditor) -> Vec<Made> {
        chain_with_bloom(auditor, true)
    }

    /// [`chain`], block 2's header committing to an empty logs bloom unless `bloom`.
    fn chain_with_bloom(auditor: &Auditor, bloom: bool) -> Vec<Made> {
        let one = make(1, B256::repeat_byte(9), &[], 100, true);
        let two = make(2, one.hash, &[transfer(auditor, 5)], 112, bloom);
        let three = make(3, two.hash, &[], 124, true);
        vec![one, two, three]
    }

    fn rpc(blocks: Vec<Made>) -> Fake {
        Fake::new(move |m, p| {
            Ok(match m {
                "eth_getBlockByNumber" => {
                    let n = crate::address_discovery::hex_u64(&p[0])?;
                    blocks[n as usize - 1].block.clone()
                }
                "eth_getBlockReceipts" => {
                    let want: B256 = serde_json::from_value(p[0].clone())?;
                    let b = blocks.iter().find(|b| b.hash == want);
                    b.map_or(Value::Null, |b| b.receipts.clone())
                }
                "eth_getRawTransactionByHash" => {
                    let want: B256 = serde_json::from_value(p[0].clone())?;
                    let raw = blocks.iter().flat_map(|b| &b.raw).find(|(h, _)| *h == want);
                    raw.map_or(Value::Null, |(_, r)| json!(format!("0x{}", hex::encode(r))))
                }
                other => anyhow::bail!("unexpected {other}"),
            })
        })
    }

    /// Seal the transfer of `amount` in block 2 of `chain` as the indexer would, or nothing.
    fn seal(d: &Path, auditor: &Auditor, chain: &[Made], amount: Option<u64>) {
        let rows: Vec<String> = amount
            .into_iter()
            .map(|amount| {
                let log = crate::rpc::Log {
                    address: USDC.into(),
                    topics: vec![auditor.schema[0].topic0.clone(), word(1), word(2)],
                    data: word(amount),
                    block_number: 2,
                    block_hash: format!("{:#x}", chain[1].hash),
                    tx_hash: format!("{:#x}", chain[1].tx_hashes[0]),
                    log_index: 0,
                    tx_index: None,
                };
                let row = auditor.registry.decode(&log).unwrap().unwrap();
                row.to_json().to_string()
            })
            .collect();
        crate::seal::test_set_table_floor(d, 0);
        crate::seal::seal_range(d, &rows, 1, 3).unwrap();
    }

    fn fields(r: &Report) -> Vec<(u64, &str)> {
        r.problems
            .iter()
            .map(|p| (p.block, p.field.as_str()))
            .collect()
    }

    #[tokio::test]
    async fn a_good_range_is_clean_at_two_requests_a_block() {
        let dir = tempfile::tempdir().unwrap();
        let auditor = crate::sealed_audit::tests::nest(dir.path(), "");
        let chain = chain(&auditor);
        seal(dir.path(), &auditor, &chain, Some(5));
        let rpc = rpc(chain);
        let r = verify_range(dir.path(), &auditor, &rpc, 1, 3)
            .await
            .unwrap();
        assert_eq!(r.problems, [], "{r:?}");
        assert_eq!((r.blocks, r.rows), (3, 1));
        assert_eq!(rpc.count("eth_getBlockByNumber"), 3);
        assert_eq!(rpc.count("eth_getBlockReceipts"), 3);
    }

    #[tokio::test]
    async fn signed_chain_audit_round_trips_offline_and_binds_the_whole_report() {
        let dir = tempfile::tempdir().unwrap();
        let auditor = crate::sealed_audit::tests::nest(dir.path(), "");
        let blocks = chain(&auditor);
        seal(dir.path(), &auditor, &blocks, Some(5));
        let report = verify_range(dir.path(), &auditor, &rpc(blocks), 1, 3)
            .await
            .unwrap();
        let key = ed25519_dalek::SigningKey::from_bytes(&[7; 32]);
        let trusted = key.verifying_key();
        let sign = |report| {
            Bundle::sign(
                &key,
                "nest".into(),
                &auditor,
                vec!["http://localhost:8545".into()],
                report,
            )
            .unwrap()
        };
        let bundle = sign(report);
        let path = dir.path().join("audit.json");
        bundle.write(&path).unwrap();
        assert!(bundle.write(&path).is_err());
        verify_bundle(&path, &hex::encode(trusted.to_bytes())).unwrap();
        let other = ed25519_dalek::SigningKey::from_bytes(&[8; 32]);
        assert!(bundle.check(&other.verifying_key()).is_err());
        let original = serde_json::to_value(&bundle).unwrap();
        for (pointer, replacement) in [
            ("/manifest/report/from", json!(2)),
            ("/manifest/report/rows", json!(0)),
            ("/manifest/endpoints/0", json!("http://localhost:1234")),
            ("/manifest/registry_hash", json!("edited")),
            ("/manifest/tool_version", json!("edited")),
        ] {
            let mut edited = original.clone();
            *edited.pointer_mut(pointer).unwrap() = replacement;
            let changed: Bundle = serde_json::from_value(edited).unwrap();
            assert!(changed
                .check(&trusted)
                .unwrap_err()
                .to_string()
                .contains("signature"));
        }
        let mut partial = bundle.manifest.report;
        partial.receipts_unverified = 1;
        let partial = sign(partial);
        assert!(partial
            .check(&trusted)
            .unwrap_err()
            .to_string()
            .contains("unverified"));
        let mut failed = partial.manifest.report;
        failed.problems.push(Problem {
            block: 2,
            field: "logs".into(),
            detail: "different value".into(),
        });
        let failed = sign(failed);
        let failed: Bundle = serde_json::from_slice(&serde_json::to_vec(&failed).unwrap()).unwrap();
        assert!(failed
            .check(&trusted)
            .unwrap_err()
            .to_string()
            .contains("block 2 (logs)"));
    }

    #[tokio::test]
    async fn a_tampered_or_missing_sealed_log_names_the_block_and_the_log() {
        for (amount, says) in [
            (Some(6), "the receipt has"),
            (None, "no sealed row holds it"),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let auditor = crate::sealed_audit::tests::nest(dir.path(), "");
            let chain = chain(&auditor);
            seal(dir.path(), &auditor, &chain, amount);
            let r = verify_range(dir.path(), &auditor, &rpc(chain), 1, 3)
                .await
                .unwrap();
            assert_eq!(fields(&r), [(2, "logs")], "{r:?}");
            assert!(r.problems[0].detail.contains("block 2 log 0"), "{r:?}");
            assert!(r.problems[0].detail.contains(says), "{r:?}");
        }
    }

    #[tokio::test]
    async fn a_served_block_that_breaks_its_own_commitments_is_named_by_field() {
        type Tamper = fn(&Auditor, &mut Vec<Made>);
        let cases: [(Tamper, &[(u64, &str)]); 3] = [
            (
                |_, c| c[1].block["timestamp"] = json!("0x71"),
                &[(2, "hash")],
            ),
            (
                |_, c| c[1].receipts[0]["logs"][0]["data"] = json!(word(6)),
                &[(2, "receipts_root")],
            ),
            (
                |_, c| c[2] = make(3, B256::repeat_byte(7), &[], 124, true),
                &[(3, "parent_hash")],
            ),
        ];
        for (tamper, want) in cases {
            let dir = tempfile::tempdir().unwrap();
            let mut auditor = crate::sealed_audit::tests::nest(dir.path(), "");
            // Off mainnet: blocks 1..=3 are not pre-Byzantium ones, whose receipts roots may be
            // unverifiable.
            auditor.chain_id = 5;
            let mut chain = chain(&auditor);
            seal(dir.path(), &auditor, &chain, Some(5));
            tamper(&auditor, &mut chain);
            let r = verify_range(dir.path(), &auditor, &rpc(chain), 1, 3)
                .await
                .unwrap();
            assert_eq!(fields(&r), want, "{r:?}");
        }
    }

    /// Below Byzantium an endpoint that serves `status` where the chain committed to a post-state
    /// root cannot have its receipts hashed: that is a named note, not a `receipts_root` failure,
    /// and the logs are still compared.
    #[tokio::test]
    async fn pre_byzantium_receipts_without_a_root_are_not_a_receipts_root_failure() {
        for (amount, want) in [(Some(5), vec![]), (Some(6), vec![(2, "logs")])] {
            let dir = tempfile::tempdir().unwrap();
            let auditor = crate::sealed_audit::tests::nest(dir.path(), "");
            let mut chain = chain(&auditor);
            // The chain committed to a different receipts root than the served receipts make.
            let mut header: Header = serde_json::from_value(chain[1].block.clone()).unwrap();
            header.receipts_root = B256::repeat_byte(0x5a);
            chain[1].hash = header.hash_slow();
            chain[1].block["receiptsRoot"] = json!(header.receipts_root);
            chain[1].block["hash"] = json!(chain[1].hash);
            chain[2] = make(3, chain[1].hash, &[], 124, true);
            seal(dir.path(), &auditor, &chain, amount);
            let r = verify_range(dir.path(), &auditor, &rpc(chain.clone()), 1, 3)
                .await
                .unwrap();
            assert_eq!(fields(&r), want, "{r:?}");
            assert_eq!(r.receipts_unverified, 1, "{r:?}");
            assert_eq!(r.rows, usize::from(amount.is_some()));
            // Off mainnet there is no such gap: the same block is a forgery.
            let mut other = crate::sealed_audit::tests::nest(dir.path(), "");
            other.chain_id = 5;
            let r = verify_range(dir.path(), &other, &rpc(chain), 1, 3)
                .await
                .unwrap();
            assert!(fields(&r).contains(&(2, "receipts_root")), "{r:?}");
            assert_eq!(r.receipts_unverified, 0);
        }
    }

    #[tokio::test]
    async fn op_stack_chains_are_refused_by_name() {
        for id in [10, 8453] {
            let e = supported(id).unwrap_err().to_string();
            assert!(e.contains("0x7e") && e.contains("OP-stack"), "{e}");
        }
        assert!(supported(1).is_ok());
    }

    /// Append Bor's state-sync pseudo-transaction and its receipt to block 2, which the header's
    /// roots (and so its hash) do not commit to.
    fn with_state_sync(chain: &mut [Made]) {
        let hash = B256::repeat_byte(0x5c);
        let zero = Address::ZERO;
        chain[1].block["transactions"].as_array_mut().unwrap().push(
            json!({"type": "0x0", "hash": hash, "nonce": "0x0", "from": zero, "to": zero,
                "gas": "0x0", "gasPrice": "0x0", "value": "0x0", "input": "0x",
                "v": "0x0", "r": "0x0", "s": "0x0", "blockNumber": "0x2",
                "transactionIndex": "0x1"}),
        );
        chain[1].receipts.as_array_mut().unwrap().push(
            json!({"type": "0x0", "status": "0x1", "cumulativeGasUsed": "0x7530", "logs": [],
                "logsBloom": Bloom::default(), "transactionHash": hash, "transactionIndex": "0x1",
                "blockNumber": "0x2", "gasUsed": "0x0", "effectiveGasPrice": "0x0",
                "from": zero, "to": zero, "contractAddress": null}),
        );
    }

    /// Blocks 1..=3 as [`chain`], block 2's state-sync pseudo-receipt holding a transfer of 7 that
    /// the header's logs bloom covers and its receipts root does not.
    fn chain_with_state_sync_log(auditor: &Auditor) -> Vec<Made> {
        let one = make(1, B256::repeat_byte(9), &[], 100, true);
        let mut two = make(2, one.hash, &[transfer(auditor, 5)], 112, true);
        let log = transfer(auditor, 7);
        let mut header: Header = serde_json::from_value(two.block.clone()).unwrap();
        header.logs_bloom.accrue_log(&log);
        two.hash = header.hash_slow();
        let txs = two.block["transactions"].clone();
        two.block = serde_json::to_value(&header).unwrap();
        two.block["hash"] = json!(two.hash);
        two.block["transactions"] = txs;
        two.block["uncles"] = json!([]);
        let three = make(3, two.hash, &[], 124, true);
        let mut chain = vec![one, two, three];
        with_state_sync(&mut chain);
        let hash = B256::repeat_byte(0x5c);
        let mut bloom = Bloom::default();
        bloom.accrue_log(&log);
        let receipt = chain[1].receipts[1].as_object_mut().unwrap();
        receipt["logs"] = json!([{"address": format!("{:#x}", log.address), "topics": log.topics(),
            "data": format!("0x{}", hex::encode(&log.data.data)), "blockNumber": "0x2",
            "transactionHash": hash, "transactionIndex": "0x1", "logIndex": "0x1",
            "removed": false}]);
        receipt["logsBloom"] = json!(bloom);
        chain
    }

    /// A state-sync receipt's logs are in the logs bloom and are sealed by the nest, though the
    /// receipts root leaves the receipt out: neither may be reported as a difference.
    #[tokio::test]
    async fn state_sync_receipt_logs_are_compared_not_dropped() {
        let sync_hash = format!("{:#x}", B256::repeat_byte(0x5c));
        for (sealed_sync, want) in [(true, vec![]), (false, vec![(2, "logs")])] {
            let dir = tempfile::tempdir().unwrap();
            let mut auditor = crate::sealed_audit::tests::nest(dir.path(), "");
            auditor.chain_id = 137;
            let chain = chain_with_state_sync_log(&auditor);
            let row = |amount, tx_hash: String, log_index| {
                let log = crate::rpc::Log {
                    address: USDC.into(),
                    topics: vec![auditor.schema[0].topic0.clone(), word(1), word(2)],
                    data: word(amount),
                    block_number: 2,
                    block_hash: format!("{:#x}", chain[1].hash),
                    tx_hash,
                    log_index,
                    tx_index: None,
                };
                let row = auditor.registry.decode(&log).unwrap().unwrap();
                row.to_json().to_string()
            };
            let mut rows = vec![row(5, format!("{:#x}", chain[1].tx_hashes[0]), 0)];
            if sealed_sync {
                rows.push(row(7, sync_hash.clone(), 1));
            }
            crate::seal::test_set_table_floor(dir.path(), 0);
            crate::seal::seal_range(dir.path(), &rows, 1, 3).unwrap();
            let r = verify_range(dir.path(), &auditor, &rpc(chain), 1, 3)
                .await
                .unwrap();
            assert_eq!(fields(&r), want, "{r:?}");
        }
    }

    /// #3141: a Polygon block ending in a state-sync pseudo-transaction is clean, and its real logs
    /// are still compared; off Polygon the same block is not.
    #[tokio::test]
    async fn a_polygon_state_sync_block_is_clean_and_its_logs_are_compared() {
        for (amount, want) in [(5, vec![]), (6, vec![(2, "logs")])] {
            let dir = tempfile::tempdir().unwrap();
            let mut auditor = crate::sealed_audit::tests::nest(dir.path(), "");
            auditor.chain_id = 137;
            let mut chain = chain(&auditor);
            with_state_sync(&mut chain);
            seal(dir.path(), &auditor, &chain, Some(amount));
            let r = verify_range(dir.path(), &auditor, &rpc(chain.clone()), 1, 3)
                .await
                .unwrap();
            assert_eq!(fields(&r), want, "{r:?}");
            auditor.chain_id = 5;
            let r = verify_range(dir.path(), &auditor, &rpc(chain), 1, 3).await;
            assert!(
                r.is_err() || fields(r.as_ref().unwrap()).contains(&(2, "transactions_root")),
                "{r:?}"
            );
        }
    }

    /// Blocks 1..=3 as [`chain`], block 2 ending in the type-0x7f state-sync transaction Bor serves
    /// from Madhugiri (PIP-74), carrying a transfer of 7. The header's transactions root, receipts
    /// root and logs bloom all cover it. Its payload is opaque here; the real one is a list of
    /// state-sync records, which only `eth_getRawTransactionByHash` serves.
    fn chain_with_canonical_state_sync(auditor: &Auditor) -> Vec<Made> {
        let one = make(1, B256::repeat_byte(9), &[], 100, true);
        let mut two = make(2, one.hash, &[transfer(auditor, 5)], 112, true);
        let log = transfer(auditor, 7);
        let mut raw = vec![0x7f];
        raw.extend(alloy_rlp::encode(vec![B256::repeat_byte(0x42)]));
        let hash = keccak256(&raw);
        let zero = Address::ZERO;
        let mut bloom = Bloom::default();
        bloom.accrue_log(&log);
        let receipt = json!({"type": "0x7f", "status": "0x1", "cumulativeGasUsed": "0x7530",
            "logs": [{"address": format!("{:#x}", log.address), "topics": log.topics(),
                "data": format!("0x{}", hex::encode(&log.data.data)), "blockNumber": "0x2",
                "transactionHash": hash, "transactionIndex": "0x1", "logIndex": "0x1",
                "removed": false}],
            "logsBloom": bloom, "transactionHash": hash, "transactionIndex": "0x1",
            "blockNumber": "0x2", "gasUsed": "0x0", "effectiveGasPrice": "0x0",
            "from": zero, "to": zero, "contractAddress": null});
        let tx = json!({"type": "0x7f", "hash": hash, "nonce": "0x0", "from": zero, "to": zero,
            "gas": "0x0", "gasPrice": "0x0", "maxFeePerGas": "0x0", "maxPriorityFeePerGas": "0x0",
            "value": "0x0", "input": "0x", "v": "0x0", "yParity": "0x0", "r": "0x0", "s": "0x0",
            "blockNumber": "0x2", "transactionIndex": "0x1"});
        // The receipts root commits to the 0x7f receipt as an EIP-1559 one under its own type byte.
        let as_1559 = |r: &Value| {
            let mut r = r.clone();
            r["type"] = json!("0x2");
            let r = serde_json::from_value::<alloy_rpc_types_eth::TransactionReceipt>(r).unwrap();
            eip2718_bytes(&r.into_primitives_receipt().inner)
        };
        let first_tx: alloy_rpc_types_eth::Transaction =
            serde_json::from_value(two.block["transactions"][0].clone()).unwrap();
        let mut sync_receipt = as_1559(&receipt);
        sync_receipt[0] = 0x7f;
        let mut header: Header = serde_json::from_value(two.block.clone()).unwrap();
        header.transactions_root = proofs::ordered_trie_root_encoded(&[
            eip2718_bytes(&first_tx.into_inner()),
            raw.clone(),
        ]);
        header.receipts_root =
            proofs::ordered_trie_root_encoded(&[as_1559(&two.receipts[0]), sync_receipt]);
        header.logs_bloom.accrue_log(&log);
        two.hash = header.hash_slow();
        let mut txs = two.block["transactions"].clone();
        txs.as_array_mut().unwrap().push(tx);
        two.block = serde_json::to_value(&header).unwrap();
        two.block["hash"] = json!(two.hash);
        two.block["transactions"] = txs;
        two.block["uncles"] = json!([]);
        two.receipts.as_array_mut().unwrap().push(receipt);
        two.raw.push((hash, raw));
        let three = make(3, two.hash, &[], 124, true);
        vec![one, two, three]
    }

    /// Madhugiri (PIP-74): a Polygon block's type-0x7f state-sync transaction is in the
    /// transactions root, the receipts root and the logs bloom. The block is clean, its logs are
    /// still compared, and the same block off Polygon is refused as an unknown transaction type.
    #[tokio::test]
    async fn a_post_madhugiri_state_sync_transaction_is_in_the_roots_and_its_logs_are_compared() {
        for (sealed_sync, want) in [(true, vec![]), (false, vec![(2, "logs")])] {
            let dir = tempfile::tempdir().unwrap();
            let mut auditor = crate::sealed_audit::tests::nest(dir.path(), "");
            auditor.chain_id = 137;
            let chain = chain_with_canonical_state_sync(&auditor);
            let sync_hash = chain[1].raw[0].0;
            let row = |amount, tx_hash: String, log_index| {
                let log = crate::rpc::Log {
                    address: USDC.into(),
                    topics: vec![auditor.schema[0].topic0.clone(), word(1), word(2)],
                    data: word(amount),
                    block_number: 2,
                    block_hash: format!("{:#x}", chain[1].hash),
                    tx_hash,
                    log_index,
                    tx_index: None,
                };
                let row = auditor.registry.decode(&log).unwrap().unwrap();
                row.to_json().to_string()
            };
            let mut rows = vec![row(5, format!("{:#x}", chain[1].tx_hashes[0]), 0)];
            if sealed_sync {
                rows.push(row(7, format!("{sync_hash:#x}"), 1));
            }
            crate::seal::test_set_table_floor(dir.path(), 0);
            crate::seal::seal_range(dir.path(), &rows, 1, 3).unwrap();
            let r = verify_range(dir.path(), &auditor, &rpc(chain.clone()), 1, 3)
                .await
                .unwrap();
            assert_eq!(fields(&r), want, "{r:?}");
            auditor.chain_id = 5;
            let e = verify_range(dir.path(), &auditor, &rpc(chain), 1, 3)
                .await
                .unwrap_err();
            assert!(format!("{e:#}").contains("0x7f"), "{e:#}");
        }
    }

    /// The RPC's raw state-sync transaction must be the bytes the roots are built of: bytes that do
    /// not hash to the served hash, or are not type 0x7f, break the transactions root.
    #[tokio::test]
    async fn a_state_sync_transaction_whose_raw_bytes_are_not_its_hash_breaks_the_transactions_root(
    ) {
        for tamper in [0x43u8, 0x7e] {
            let dir = tempfile::tempdir().unwrap();
            let mut auditor = crate::sealed_audit::tests::nest(dir.path(), "");
            auditor.chain_id = 137;
            let mut chain = chain_with_canonical_state_sync(&auditor);
            let raw = &mut chain[1].raw[0].1;
            if tamper == 0x7e {
                raw[0] = 0x7e;
            } else {
                *raw.last_mut().unwrap() = tamper;
            }
            seal(dir.path(), &auditor, &chain, Some(5));
            let r = verify_range(dir.path(), &auditor, &rpc(chain), 1, 3)
                .await
                .unwrap();
            assert_eq!(fields(&r), [(2, "transactions_root")], "{r:?}");
        }
    }

    /// #3141: Arbitrum and its like are refused by name, and a block holding a type no Ethereum
    /// envelope has is an error naming the type rather than an unparsable body.
    #[tokio::test]
    async fn arbitrum_is_refused_by_name_and_an_unknown_tx_type_is_named() {
        for id in [42161, 42170, 421614, 324] {
            let e = supported(id).unwrap_err().to_string();
            assert!(
                e.contains("does not support") && !e.contains("OP-stack"),
                "{e}"
            );
        }
        assert!(supported(42161)
            .unwrap_err()
            .to_string()
            .contains("Arbitrum"));
        assert!(supported(137).is_ok());
        let dir = tempfile::tempdir().unwrap();
        let auditor = crate::sealed_audit::tests::nest(dir.path(), "");
        let mut chain = chain(&auditor);
        chain[1].block["transactions"]
            .as_array_mut()
            .unwrap()
            .push(json!({"type": "0x6a", "hash": B256::repeat_byte(1)}));
        let e = verify_range(dir.path(), &auditor, &rpc(chain), 1, 3)
            .await
            .unwrap_err();
        assert!(format!("{e:#}").contains("0x6a"), "{e:#}");
    }

    /// A header whose hash and roots hold, and whose logs bloom the receipts' logs do not make.
    #[tokio::test]
    async fn a_logs_bloom_the_receipts_do_not_make_is_named() {
        let dir = tempfile::tempdir().unwrap();
        let auditor = crate::sealed_audit::tests::nest(dir.path(), "");
        let chain = chain_with_bloom(&auditor, false);
        seal(dir.path(), &auditor, &chain, Some(5));
        let r = verify_range(dir.path(), &auditor, &rpc(chain), 1, 3)
            .await
            .unwrap();
        assert_eq!(fields(&r), [(2, "logs_bloom")], "{r:?}");
    }

    /// The nest sealed block 2 from a fork; the chain's block 2 is another block with no transfer.
    #[tokio::test]
    async fn a_row_from_a_reorged_block_is_reported_not_repaired() {
        let dir = tempfile::tempdir().unwrap();
        let auditor = crate::sealed_audit::tests::nest(dir.path(), "");
        let mut chain = chain(&auditor);
        seal(dir.path(), &auditor, &chain, Some(5));
        let catalogue = dir
            .path()
            .join(crate::seal::SEGMENTS_DIR)
            .join(crate::seal::MANIFEST_FILE);
        let manifest = std::fs::read(&catalogue).unwrap();
        chain[1] = make(2, chain[0].hash, &[], 113, true);
        chain[2] = make(3, chain[1].hash, &[], 124, true);
        let r = verify_range(dir.path(), &auditor, &rpc(chain), 1, 3)
            .await
            .unwrap();
        assert_eq!(fields(&r), [(2, "block_hash"), (2, "logs")], "{r:?}");
        assert!(r.problems[1].detail.contains("no receipt has it"), "{r:?}");
        assert_eq!(
            std::fs::read(&catalogue).unwrap(),
            manifest,
            "the sealed catalogue is untouched"
        );
    }

    #[test]
    fn a_transactions_hash_is_its_own_bytes_hash() {
        let tx = TxEip1559 {
            chain_id: 1,
            nonce: 3,
            ..Default::default()
        };
        let signed = Signed::new_unhashed(tx, Signature::test_signature());
        let want = *signed.hash();
        assert_eq!(tx_hash(&TxEnvelope::Eip1559(signed)), want);
        let legacy = Signed::new_unhashed(
            alloy_consensus::TxLegacy::default(),
            Signature::test_signature(),
        );
        let want = *legacy.hash();
        assert_eq!(tx_hash(&TxEnvelope::Legacy(legacy)), want);
    }
}

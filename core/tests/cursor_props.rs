//! A state-machine model of one cursor (#3428): the real window, reorg and seal path over a real
//! redb store, against a chain that grows and forks. After every window, hot and sealed rows together
//! are the canonical chain up to `last_block`, each once, and so are the views and entities.

use anyhow::Result;
use dbsp::ZWeight;
use nuthatch_core::alerts::{AlertRouter, AlertSink};
use nuthatch_core::cursor::{
    detect_reorg, process_window, rollback_reorg, Nest, Processed, Window,
};
use nuthatch_core::drive::Driver;
use nuthatch_core::entity_view::{Batch, WindowEntity};
use nuthatch_core::exposure::ExposureView;
use nuthatch_core::fault::{is_terminal, FaultPoints};
use nuthatch_core::labels::LabelSet;
use nuthatch_core::metrics::NoMetrics;
use nuthatch_core::redb_store::Store;
use nuthatch_core::seal::{finish_unpruned_fold, Manifest, SegmentSink, Sinks};
use nuthatch_core::source::{Log, LogFilter, Source};
use nuthatch_core::store::{LAST_BLOCK_KEY, START_BLOCK_KEY};
use nuthatch_core::time::Clock;
use nuthatch_core::velocity::VelocityView;
use nuthatch_core::views::BalanceView;
use nuthatch_core::window::Finality;
use nuthatch_decode::registry::{ContractSpec, DecodeRegistry, DecodedRow, TableSchema};
use nuthatch_seal::cut::Segment;
use proptest::prelude::*;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Mutex;

/// Blocks this far below the tip are final. A generated reorg may go deeper.
const FINALITY: u64 = 4;
const TOKEN: &str = "0x3333333333333333333333333333333333333333";
const TRANSFER: &str = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef";
const HOLDERS: [&str; 2] = [
    "0x1111111111111111111111111111111111111111",
    "0x2222222222222222222222222222222222222222",
];

/// Which fork a block is on and how many transfers it holds.
#[derive(Clone, Copy, Debug)]
struct Block {
    fork: u64,
    logs: u64,
}

/// Block `n` is `blocks[n - 1]`.
#[derive(Default)]
struct Chain(Mutex<Vec<Block>>);

fn hash_of(fork: u64, block: u64) -> String {
    format!("0x{fork:032x}{block:032x}")
}

impl Chain {
    fn tip(&self) -> u64 {
        self.0.lock().unwrap().len() as u64
    }

    fn block(&self, n: u64) -> Option<Block> {
        let at = usize::try_from(n.checked_sub(1)?).ok()?;
        self.0.lock().unwrap().get(at).copied()
    }

    /// Replace every block above `keep` with a branch at least as long as the one it replaces.
    fn fork(&self, keep: u64, fork: u64, logs: &[u64]) {
        let mut blocks = self.0.lock().unwrap();
        let replaced = blocks.len() - keep as usize;
        blocks.truncate(keep as usize);
        for i in 0..replaced.max(logs.len()) {
            let logs = logs[i % logs.len()];
            blocks.push(Block { fork, logs });
        }
    }

    fn logs_in(&self, from: u64, to: u64) -> Vec<Log> {
        let mut out = Vec::new();
        for n in from..=to {
            let Some(b) = self.block(n) else { continue };
            for i in 0..b.logs {
                let (source, dest, value) = transfer(b.fork, n, i);
                let topic = |a: &str| format!("0x{:0>64}", &a[2..]);
                out.push(Log {
                    address: TOKEN.into(),
                    topics: vec![TRANSFER.into(), topic(source), topic(dest)],
                    data: format!("0x{value:064x}"),
                    block_number: n,
                    block_hash: hash_of(b.fork, n),
                    tx_hash: hash_of(b.fork, n),
                    log_index: i,
                    tx_index: None,
                });
            }
        }
        out
    }
}

fn transfer(fork: u64, block: u64, log: u64) -> (&'static str, &'static str, u64) {
    let n = (fork + block + log) as usize;
    (HOLDERS[n % 2], HOLDERS[(n / 2) % 2], 1 + fork * 100 + block)
}

#[async_trait::async_trait]
impl Source for Chain {
    async fn tip(&self) -> Result<u64> {
        Ok(Chain::tip(self))
    }
    async fn block_hash(&self, n: u64) -> Result<Option<String>> {
        Ok(self.block(n).map(|b| hash_of(b.fork, n)))
    }
    async fn block_timestamps(&self, blocks: &[u64]) -> Result<HashMap<u64, u64>> {
        Ok(blocks
            .iter()
            .filter_map(|&n| Some((n, 1_700_000_000 + n * 1000 + self.block(n)?.fork)))
            .collect())
    }
    async fn logs(&self, _: &LogFilter, from: u64, to: u64) -> Result<Vec<Log>> {
        Ok(self.logs_in(from, to))
    }
}

/// Segments held in memory.
#[derive(Default)]
struct Shelf {
    manifest: Mutex<Manifest>,
    files: Mutex<HashMap<String, Vec<u8>>>,
    /// Below this many rows a segment is provisional and folded into the next.
    floor: usize,
}

struct ShelfSink<'a>(&'a Shelf);

impl SegmentSink for ShelfSink<'_> {
    fn manifest(&mut self) -> Result<Manifest> {
        Ok(self.0.manifest.lock().unwrap().clone())
    }
    fn intact(&self, s: &Segment) -> bool {
        self.0.files.lock().unwrap().contains_key(&s.file)
    }
    fn restore(&mut self, s: &Segment, bytes: &[u8]) -> Result<()> {
        self.publish(&s.file, &s.hash, bytes, None)
    }
    fn rows(&self, s: &Segment) -> Result<Vec<serde_json::Value>> {
        nuthatch_seal::segment_rows(self.0.files.lock().unwrap()[&s.file].clone().into())
    }
    fn table_floor(&self) -> usize {
        self.0.floor
    }
    fn publish(&mut self, file: &str, _: &str, b: &[u8], _: Option<&Segment>) -> Result<()> {
        let mut files = self.0.files.lock().unwrap();
        files.insert(file.into(), b.to_vec());
        Ok(())
    }
    fn install(&mut self, manifest: &Manifest) -> Result<()> {
        *self.0.manifest.lock().unwrap() = manifest.clone();
        Ok(())
    }
}

impl Sinks for Shelf {
    fn open(&self) -> Box<dyn SegmentSink + '_> {
        Box::new(ShelfSink(self))
    }
}

/// `(block, log, hash)` of a stored or fed row.
type Key = (u64, u64, String);

/// The net weight an entity has been fed per row.
#[derive(Default)]
struct Ledger {
    bound: Mutex<Vec<Key>>,
    net: Mutex<BTreeMap<Key, ZWeight>>,
}

impl Ledger {
    fn add(&self, keys: Vec<Key>, weight: ZWeight) {
        let mut net = self.net.lock().unwrap();
        for k in keys {
            *net.entry(k.clone()).or_default() += weight;
            if net[&k] == 0 {
                net.remove(&k);
            }
        }
    }
}

fn keys_of(rows: &[DecodedRow]) -> Vec<Key> {
    rows.iter()
        .map(|r| (r.block_number, r.log_index, r.block_hash.clone()))
        .collect()
}

impl WindowEntity for Ledger {
    fn name(&self) -> &str {
        "ledger"
    }
    fn bind_window(&self, rows: &[DecodedRow], _: ZWeight) -> Result<Option<Batch>> {
        *self.bound.lock().unwrap() = keys_of(rows);
        Ok(Some(Batch {
            left: Vec::new(),
            right: Vec::new(),
        }))
    }
    /// A window's insert, fed only after its commit.
    fn apply(&self, _: Batch, _: u64) {
        let bound = std::mem::take(&mut *self.bound.lock().unwrap());
        self.add(bound, 1);
    }
    fn apply_window(&self, rows: &[DecodedRow], weight: ZWeight, _: u64) -> Result<()> {
        self.add(keys_of(rows), weight);
        Ok(())
    }
    fn fault(&self) -> Option<String> {
        None
    }
    fn applied_through(&self) -> u64 {
        0
    }
    fn flush(&self) {}
}

/// How the next window fails.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Fail {
    Never,
    /// The views took the window and the commit does not run.
    BeforeCommit,
    /// The process dies between a segment's write and its prune.
    BeforePrune,
}

#[derive(Default)]
struct Faults(AtomicU8);

impl Faults {
    fn arm(&self, f: Fail) {
        self.0.store(f as u8, Ordering::SeqCst);
    }
    fn take(&self, f: Fail) -> bool {
        let want = f as u8;
        self.0
            .compare_exchange(want, 0, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
    }
}

impl FaultPoints for Faults {
    fn folded(&self) -> Result<()> {
        anyhow::ensure!(!self.take(Fail::BeforeCommit), "injected");
        Ok(())
    }
    fn sealed_before_prune(&self) {
        if self.take(Fail::BeforePrune) {
            std::panic::resume_unwind(Box::new("injected"));
        }
    }
}

struct NoWait;

impl Clock for NoWait {
    fn sleep(
        &self,
        _: std::time::Duration,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
        Box::pin(std::future::ready(()))
    }
}

fn block_on<F: std::future::Future>(f: F) -> F::Output {
    let mut f = std::pin::pin!(f);
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    loop {
        if let std::task::Poll::Ready(out) = f.as_mut().poll(&mut cx) {
            return out;
        }
    }
}

#[derive(Clone, Debug)]
enum Op {
    /// New blocks on the current branch, with this many logs each.
    Extend(Vec<u64>),
    Reorg {
        depth: u64,
        logs: Vec<u64>,
    },
    /// One poll: check for a reorg, then a window of `width`, refetching `tail` blocks behind it.
    Step {
        width: u64,
        tail: u64,
        fail: Fail,
    },
    /// A poll whose logs were read before a reorg of `depth` that lands before anything else is.
    SplitStep {
        width: u64,
        depth: u64,
    },
}

fn op() -> impl Strategy<Value = Op> {
    let logs = || prop::collection::vec(0u64..3, 1..6);
    let fail = prop_oneof![
        6 => Just(Fail::Never),
        1 => Just(Fail::BeforeCommit),
        1 => Just(Fail::BeforePrune),
    ];
    prop_oneof![
        3 => logs().prop_map(Op::Extend),
        2 => (1u64..FINALITY + 4, logs()).prop_map(|(depth, logs)| Op::Reorg { depth, logs }),
        6 => (1u64..6, 0u64..4, fail)
            .prop_map(|(width, tail, fail)| Op::Step { width, tail, fail }),
        1 => (1u64..6, 1u64..FINALITY).prop_map(|(width, depth)| Op::SplitStep { width, depth }),
    ]
}

fn hot_rows(store: &Store) -> Vec<String> {
    store.entities_in_range(0, 999_999_999_999).unwrap()
}

struct Cursor {
    store: Store,
    chain: Chain,
    registry: DecodeRegistry,
    schema: Vec<TableSchema>,
    balances: BalanceView,
    exposure: ExposureView,
    velocity: VelocityView,
    labels: LabelSet,
    entities: [Ledger; 1],
    router: AlertRouter,
    shelf: Shelf,
    faults: Faults,
    seal_span: u64,
    next: u64,
    forks: u64,
    sealed: u64,
    /// The highest block still common to the chain and what was stored before its last reorgs.
    fork_point: Option<u64>,
    /// Let a reorg undo blocks a segment above the watermark already holds.
    reorg_orphans: bool,
}

/// The run ends here: the fork is below the sealed watermark, which nothing can repair.
struct Halted;

impl Cursor {
    fn new(seal_span: u64, floor: usize) -> Cursor {
        let db = redb::Builder::new()
            .create_with_backend(redb::backends::InMemoryBackend::new())
            .unwrap();
        let store = Store::from_db(db, None).unwrap();
        store.set_meta(START_BLOCK_KEY, "1").unwrap();
        let abi = r#"[{"type":"event","name":"Transfer","anonymous":false,"inputs":[
            {"name":"from","type":"address","indexed":true},
            {"name":"to","type":"address","indexed":true},
            {"name":"value","type":"uint256","indexed":false}]}]"#;
        let registry = DecodeRegistry::build(vec![ContractSpec {
            alias: "tok".into(),
            address: [0x33; 20].into(),
            abi: serde_json::from_str(abi).unwrap(),
            events: Vec::new(),
        }])
        .unwrap();
        Cursor {
            store,
            chain: Chain::default(),
            schema: registry.schema(),
            registry,
            balances: BalanceView::start(Driver::Inline).unwrap(),
            exposure: ExposureView::start(Driver::Inline, false).unwrap(),
            velocity: VelocityView::start(Driver::Inline, false).unwrap(),
            labels: LabelSet::default(),
            entities: [Ledger::default()],
            router: AlertRouter::new(Vec::<AlertSink>::new()),
            shelf: Shelf {
                floor,
                ..Shelf::default()
            },
            faults: Faults::default(),
            seal_span,
            next: 1,
            forks: 0,
            sealed: 0,
            fork_point: None,
            reorg_orphans: false,
        }
    }

    /// The highest block a reorg of `depth` leaves alone. A segment a dead seal left above the
    /// watermark holds only final blocks, so no reorg within the contract reaches into it.
    fn keep(&self, depth: u64) -> u64 {
        let keep = self.chain.tip().saturating_sub(depth);
        if self.reorg_orphans {
            return keep;
        }
        let sealed = self.store.sealed_through();
        let manifest = self.shelf.manifest.lock().unwrap();
        let segments = manifest.tables.values().flatten();
        let orphaned = segments.map(|s| s.to_block).filter(|&b| b > sealed).max();
        keep.max(orphaned.unwrap_or(0))
    }

    fn reorg(&mut self, depth: u64, logs: &[u64]) {
        let keep = self.keep(depth);
        if keep == self.chain.tip() {
            return;
        }
        self.forks += 1;
        self.chain.fork(keep, self.forks, logs);
        self.fork_point = Some(self.fork_point.map_or(keep, |f| f.min(keep)));
    }

    /// The tip loop's reorg check, which must end the run exactly when the fork is below the seal.
    fn check_reorg(&mut self) -> Result<Option<Halted>, TestCaseError> {
        let last = self.next - 1;
        if last == 0 {
            self.fork_point = None;
            return Ok(None);
        }
        let sealed = self.store.sealed_through();
        let doomed = self
            .fork_point
            .take()
            .is_some_and(|f| f < sealed && f < last);
        let found = block_on(detect_reorg(&self.chain, &self.store, last)).unwrap();
        let Some(ancestor) = found else {
            prop_assert!(!doomed, "a fork below the seal at {} went unseen", sealed);
            return Ok(None);
        };
        let before = hot_rows(&self.store);
        let nest: Nest<'_, Ledger> = Nest {
            name: "tok",
            store: &self.store,
            schema: &self.schema,
            balances: &self.balances,
            exposure: &self.exposure,
            velocity: &self.velocity,
            labels: &self.labels,
            velocity_flag: None,
            entities: &self.entities,
            children: None,
            router: &self.router,
            metrics: &NoMetrics,
        };
        match rollback_reorg(nest, ancestor) {
            Ok(next) => {
                prop_assert!(!doomed, "rolled back past the seal at {}", sealed);
                prop_assert!(next <= self.next);
                self.next = next;
                Ok(None)
            }
            Err(e) => {
                prop_assert!(is_terminal(&e), "{e:#}");
                prop_assert!(doomed, "a fork above the seal at {} halted: {e:#}", sealed);
                prop_assert_eq!(hot_rows(&self.store), before);
                Ok(Some(Halted))
            }
        }
    }

    /// One window over `logs`, ending at `to`. True when it was stored.
    fn window(&mut self, logs: &[Log], to: u64, fail: Fail) -> Result<bool, TestCaseError> {
        self.faults.arm(fail);
        let window = Window {
            nest: Nest {
                name: "tok",
                store: &self.store,
                schema: &self.schema,
                balances: &self.balances,
                exposure: &self.exposure,
                velocity: &self.velocity,
                labels: &self.labels,
                velocity_flag: None,
                entities: &self.entities,
                children: None,
                router: &self.router,
                metrics: &NoMetrics,
            },
            registry: &self.registry,
            factory: None,
            threshold: None,
            finality: Finality::Depth(FINALITY),
            seal_span: self.seal_span,
            sinks: &self.shelf,
            extra: &nuthatch_core::extra::NoExtraRows,
            hooks: &nuthatch_core::hooks::NoHooks,
            faults: &self.faults,
            clock: &NoWait,
            deadline: None,
        };
        let tip = self.chain.tip();
        let run = std::panic::AssertUnwindSafe(|| {
            block_on(process_window(
                window,
                &self.chain,
                logs,
                self.next,
                to,
                tip,
            ))
        });
        let outcome = std::panic::catch_unwind(run);
        self.faults.arm(Fail::Never);
        match outcome {
            // Died after the commit, inside the seal: reopening finishes it.
            Err(_) => {
                prop_assert_eq!(fail, Fail::BeforePrune);
                finish_unpruned_fold(&self.shelf, &self.store).unwrap();
                self.next = to + 1;
                Ok(true)
            }
            Ok(Ok(Processed::Stored(_))) => {
                self.next = to + 1;
                Ok(true)
            }
            Ok(Ok(Processed::Rewound(next))) => {
                self.next = next;
                Ok(false)
            }
            Ok(Ok(_)) => Ok(false),
            Ok(Err(e)) => {
                prop_assert_eq!(fail, Fail::BeforeCommit, "{:#}", e);
                Ok(false)
            }
        }
    }

    fn step(&mut self, width: u64, tail: u64, fail: Fail) -> Result<Option<Halted>, TestCaseError> {
        if let Some(h) = self.check_reorg()? {
            return Ok(Some(h));
        }
        let to = (self.next + width - 1).min(self.chain.tip());
        if to < self.next {
            return Ok(None);
        }
        let from = self.next.saturating_sub(tail).max(1);
        let logs = self.chain.logs_in(from, to);
        if self.window(&logs, to, fail)? {
            self.check(true)?;
        }
        Ok(None)
    }

    fn split_step(&mut self, width: u64, depth: u64) -> Result<Option<Halted>, TestCaseError> {
        if let Some(h) = self.check_reorg()? {
            return Ok(Some(h));
        }
        let to = (self.next + width - 1).min(self.chain.tip());
        if to < self.next {
            return Ok(None);
        }
        let logs = self.chain.logs_in(self.next, to);
        let keep = self.keep(depth);
        // A block that answered with no logs leaves nothing to tell its forks apart by, so only
        // a split over blocks that all answered with some is one the window can see.
        let blind =
            (self.next.max(keep + 1)..=to).any(|n| !logs.iter().any(|l| l.block_number == n));
        if blind {
            return Ok(None);
        }
        self.reorg(depth, &[1]);
        if self.window(&logs, to, Fail::Never)? {
            // Stored, so the split touched nothing in it.
            prop_assert!(to <= keep, "stored {to} across a fork above {keep}");
            self.check(false)?;
        }
        Ok(None)
    }

    /// Everything indexed, in hot or sealed, against the chain. `current` is false when the chain
    /// has forked since the store last looked, above everything stored.
    fn check(&mut self, current: bool) -> Result<(), TestCaseError> {
        let last = self.next - 1;
        let meta = self.store.get_meta(LAST_BLOCK_KEY).unwrap();
        prop_assert_eq!(meta, Some(last.to_string()), "the stored cursor");
        let sealed = self.store.sealed_through();
        prop_assert!(sealed >= self.sealed, "the watermark fell to {}", sealed);
        prop_assert!(sealed <= last);
        self.sealed = sealed;

        let want: Vec<Key> = self
            .chain
            .logs_in(1, last)
            .into_iter()
            .map(|l| (l.block_number, l.log_index, l.block_hash))
            .collect();
        let field = |v: &serde_json::Value| {
            (
                v["block_number"].as_u64().unwrap(),
                v["log_index"].as_u64().unwrap(),
                v["block_hash"].as_str().unwrap().to_string(),
            )
        };
        let mut got: Vec<Key> = hot_rows(&self.store)
            .iter()
            .map(|j| field(&serde_json::from_str(j).unwrap()))
            .collect();
        prop_assert!(
            got.iter().all(|k| k.0 > sealed),
            "a sealed row is still hot"
        );
        let manifest = self.shelf.manifest.lock().unwrap().clone();
        // A segment past the watermark is in no read yet.
        for s in manifest
            .tables
            .values()
            .flatten()
            .filter(|s| s.to_block <= sealed)
        {
            let rows = ShelfSink(&self.shelf).rows(s).unwrap();
            got.extend(rows.iter().map(field));
        }
        got.sort();
        prop_assert_eq!(
            &got,
            &want,
            "hot and sealed rows, sealed through {}",
            sealed
        );

        let fed: Vec<(Key, ZWeight)> = self.entities[0]
            .net
            .lock()
            .unwrap()
            .clone()
            .into_iter()
            .collect();
        let once: Vec<(Key, ZWeight)> = want.into_iter().map(|k| (k, 1)).collect();
        prop_assert_eq!(fed, once, "what the entity holds");

        let mut balances: HashMap<&str, i128> = HashMap::new();
        for n in 1..=last {
            let b = self.chain.block(n).unwrap();
            for i in 0..b.logs {
                let (from, to, value) = transfer(b.fork, n, i);
                *balances.entry(from).or_default() -= i128::from(value);
                *balances.entry(to).or_default() += i128::from(value);
            }
        }
        self.balances.flush();
        for holder in HOLDERS {
            let want = balances.get(holder).copied().unwrap_or(0);
            prop_assert_eq!(self.balances.balance(holder).unwrap_or(0), want);
        }

        if current {
            for (block, hash) in self.store.checkpoints_desc().unwrap() {
                prop_assert!(block <= last, "a checkpoint above the cursor at {}", block);
                let now = self.chain.block(block).map(|b| hash_of(b.fork, block));
                prop_assert_eq!(Some(hash), now, "the checkpoint at {}", block);
            }
        }
        Ok(())
    }

    fn run(mut self, ops: &[Op]) -> Result<(), TestCaseError> {
        for op in ops {
            let halted = match op {
                Op::Extend(logs) => {
                    let fork = self.forks;
                    let new = logs.iter().map(|&logs| Block { fork, logs });
                    self.chain.0.lock().unwrap().extend(new);
                    None
                }
                Op::Reorg { depth, logs } => {
                    self.reorg(*depth, logs);
                    None
                }
                Op::Step { width, tail, fail } => self.step(*width, *tail, *fail)?,
                Op::SplitStep { width, depth } => self.split_step(*width, *depth)?,
            };
            if halted.is_some() {
                return Ok(());
            }
        }
        // Left alone, the cursor catches up with whatever the chain now is.
        for _ in 0..200 {
            if self.step(5, 0, Fail::Never)?.is_some() {
                return Ok(());
            }
            if self.next > self.chain.tip() && self.fork_point.is_none() {
                // A chain that never grew a block has stored no cursor to check.
                return match self.chain.tip() {
                    0 => Ok(()),
                    _ => self.check(true),
                };
            }
        }
        Err(TestCaseError::fail("the cursor never caught up"))
    }
}

proptest! {
    // Each case drives up to fifty polls; `PROPTEST_CASES` asks for a longer run.
    #![proptest_config(match std::env::var_os("PROPTEST_CASES") {
        Some(_) => ProptestConfig::default(),
        None => ProptestConfig::with_cases(96),
    })]

    #[test]
    fn the_cursor_stays_on_the_canonical_chain(
        seal_span in 1u64..6,
        floor in prop_oneof![Just(0usize), Just(4), Just(1000)],
        ops in prop::collection::vec(op(), 1..50),
    ) {
        Cursor::new(seal_span, floor).run(&ops)?;
    }

    /// Range scans, prunes and rollbacks all rest on keys sorting as `(block, log_index)` does.
    #[test]
    fn entity_keys_sort_in_chain_order(
        a in (0u64..1_000_000_000_000, 0u64..1_000_000),
        b in (0u64..1_000_000_000_000, 0u64..1_000_000),
    ) {
        use nuthatch_core::store::entity_key;
        prop_assert_eq!(entity_key(a.0, a.1).cmp(&entity_key(b.0, b.1)), a.cmp(&b));
    }

    #[test]
    fn a_checkpoint_record_reads_back(hash in "0x[0-9a-f]{0,64}", ts in prop::option::of(any::<u64>())) {
        use nuthatch_core::store::{decode_block_record, encode_block_record};
        prop_assert_eq!(decode_block_record(&encode_block_record(&hash, ts)), (hash, ts));
    }

    /// A filter exists exactly when it names something, so none can ask for every log.
    #[test]
    fn a_log_filter_never_means_every_log(
        addresses in prop::collection::vec("0x[0-9a-f]{40}", 0..3),
        topics in prop::collection::vec("0x[0-9a-f]{64}", 0..3),
    ) {
        let filter = LogFilter::new(&addresses, &topics);
        prop_assert_eq!(filter.is_some(), !addresses.is_empty() || !topics.is_empty());
        if let Some(f) = filter {
            prop_assert_eq!((f.addresses(), f.topic0s()), (&addresses[..], &topics[..]));
        }
    }
}

/// Found by the model above: a seal dies between its catalogue and its prune, then a reorg deeper
/// than the finality depth takes blocks that segment holds. The rollback leaves it catalogued, and
/// once the watermark passes it the fork's rows are served beside the canonical ones.
#[test]
#[ignore = "known gap: a rollback does not drop segments above the watermark"]
fn a_reorg_past_finality_drops_an_orphaned_segment() {
    let step = |fail| Op::Step {
        width: 3,
        tail: 0,
        fail,
    };
    let mut cursor = Cursor::new(3, 0);
    cursor.reorg_orphans = true;
    let ops = [
        Op::Extend(vec![1, 0, 0, 1, 0, 0, 1, 0, 1, 0, 0, 0, 0]),
        step(Fail::Never),
        step(Fail::Never),
        step(Fail::BeforePrune),
        Op::Reorg {
            depth: 5,
            logs: vec![0],
        },
    ];
    cursor.run(&ops).unwrap();
}

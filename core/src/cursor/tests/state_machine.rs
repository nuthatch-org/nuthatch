//! #3428: random sequences of mine, reorg, window, replay and failed-commit transitions over the
//! real hot store and sealer, checked against a model chain after every one.

use super::*;
use crate::fault::FaultPoints;
use crate::redb_store::Store;
use proptest::prelude::*;

/// Finality depth: the model chain never reorgs deeper than this, except where a case says so.
const DEPTH: u64 = 3;
const HOLDERS: [&str; 3] = [ALICE, BOB, "0x4444444444444444444444444444444444444444"];

/// (sender, receiver, value); sender 0 is a mint, `n` is `HOLDERS[n - 1]`.
type Tx = (usize, usize, u64);

#[derive(Clone, Debug)]
struct Block {
    /// Unique per mined block, so it stands for the hash of the whole prefix ending here.
    id: u64,
    txs: Vec<Tx>,
}

struct Canon(Mutex<Vec<Block>>);

impl Canon {
    fn hash(b: &Block) -> String {
        hash_of(b.id)
    }
    fn blocks(&self) -> Vec<Block> {
        self.0.lock().unwrap().clone()
    }
    fn tip_height(&self) -> u64 {
        self.0.lock().unwrap().len() as u64 - 1
    }
    fn fetch(&self, from: u64, to: u64) -> Vec<Log> {
        let chain = self.0.lock().unwrap();
        let mut logs = Vec::new();
        for n in from..=to {
            let b = &chain[n as usize];
            for (i, &(from, to, value)) in b.txs.iter().enumerate() {
                let from = from.checked_sub(1).map_or(ZERO, |h| HOLDERS[h]);
                let mut log = transfer_log(n, i as u64, from, HOLDERS[to], value);
                log.block_hash = Canon::hash(b);
                log.tx_hash = Canon::hash(b);
                logs.push(log);
            }
        }
        logs
    }
}

#[async_trait::async_trait]
impl Source for Canon {
    async fn tip(&self) -> Result<u64> {
        Ok(self.tip_height())
    }
    async fn block_hash(&self, n: u64) -> Result<Option<String>> {
        Ok(self.0.lock().unwrap().get(n as usize).map(Canon::hash))
    }
    async fn block_timestamps(&self, blocks: &[u64]) -> Result<HashMap<u64, u64>> {
        let chain = self.0.lock().unwrap();
        Ok(blocks
            .iter()
            .filter_map(|&n| Some((n, 1_700_000_000 + chain.get(n as usize)?.id)))
            .collect())
    }
    async fn logs(&self, _: &crate::source::LogFilter, _: u64, _: u64) -> Result<Vec<Log>> {
        unreachable!()
    }
}

/// Fails the window after the views are fed and before the store commit.
struct FailCommit;

impl FaultPoints for FailCommit {
    fn folded(&self) -> Result<()> {
        anyhow::bail!("injected")
    }
}

#[derive(Clone, Debug)]
enum Op {
    Mine(Vec<Vec<Tx>>),
    Reorg(u64, Vec<Vec<Tx>>),
    /// The loop's own order: reorg check, rollback, one window.
    Step(u64),
    /// The chain reorgs after the window's logs were read.
    StaleLogs(u64, u64, Vec<Vec<Tx>>),
    /// A window that starts this far below the cursor, as a refetched tail does.
    Replay(u64, u64),
    FailedCommit(u64),
}

struct Machine {
    chain: Canon,
    minted: u64,
    /// The blocks the store claims to hold, `0..=last_block`, as they were when committed.
    held: Vec<Block>,
    sealed: u64,
    store: Store,
    schema: Vec<TableSchema>,
    registry: DecodeRegistry,
    balances: BalanceView,
    exposure: ExposureView,
    velocity: VelocityView,
    labels: LabelSet,
    entities: Vec<Recorder>,
    router: AlertRouter,
    shelf: Shelf,
    seal_span: u64,
    _dir: tempfile::TempDir,
}

impl Machine {
    fn new(seal_span: u64) -> Machine {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("hot.redb")).unwrap();
        store.set_meta(START_BLOCK_KEY, "1").unwrap();
        let registry = token();
        let genesis = Block {
            id: 0,
            txs: Vec::new(),
        };
        Machine {
            chain: Canon(Mutex::new(vec![genesis.clone()])),
            minted: 0,
            held: vec![genesis],
            sealed: 0,
            store,
            schema: registry.schema(),
            registry,
            balances: BalanceView::start(Driver::Inline).unwrap(),
            exposure: ExposureView::start(Driver::Inline, false).unwrap(),
            velocity: VelocityView::start(Driver::Inline, false).unwrap(),
            labels: LabelSet::default(),
            entities: vec![Recorder::default()],
            router: AlertRouter::new(Vec::<alerts::AlertSink>::new()),
            shelf: Shelf::default(),
            seal_span,
            _dir: dir,
        }
    }

    fn last(&self) -> u64 {
        self.held.len() as u64 - 1
    }

    /// Replace the top `depth` blocks with a branch at least as long.
    fn reorg(&mut self, depth: u64, mut branch: Vec<Vec<Tx>>) -> u64 {
        let fork = self.chain.tip_height().saturating_sub(depth);
        let replaced = self.chain.tip_height() - fork;
        self.chain.0.lock().unwrap().truncate(fork as usize + 1);
        if branch.len() < replaced as usize {
            branch.resize(replaced as usize, Vec::new());
        }
        self.mine(branch);
        fork
    }

    fn mine(&mut self, blocks: impl IntoIterator<Item = Vec<Tx>>) {
        for txs in blocks {
            self.minted += 1;
            let id = self.minted;
            self.chain.0.lock().unwrap().push(Block { id, txs });
        }
    }

    fn nest(&self) -> Nest<'_, Recorder> {
        Nest {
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
        }
    }

    /// The reorg check and rollback. An error leaves the model as it was.
    fn sync(&mut self) -> Result<()> {
        if self.store.get_meta(LAST_BLOCK_KEY)?.is_none() {
            return Ok(());
        }
        let found = block_on(detect_reorg(&self.chain, &self.store, self.last()))?;
        if let Some(ancestor) = found {
            rollback_reorg(self.nest(), ancestor)?;
            self.held.truncate(ancestor as usize + 1);
        }
        let chain = self.chain.blocks();
        for (n, b) in self.held.iter().enumerate() {
            assert_eq!(
                b.id, chain[n].id,
                "block {n} survived the reorg check off the chain"
            );
        }
        Ok(())
    }

    /// `tip` is the height read before `logs` were.
    fn window(
        &mut self,
        logs: &[Log],
        next: u64,
        to: u64,
        tip: u64,
        fail: bool,
    ) -> Result<Processed> {
        let bound = self.entities[0].1.lock().unwrap().len();
        let window = Window {
            nest: self.nest(),
            registry: &self.registry,
            factory: None,
            threshold: None,
            finality: Finality::Depth(DEPTH),
            seal_span: self.seal_span,
            sinks: &self.shelf,
            extra: &crate::extra::NoExtraRows,
            hooks: &crate::hooks::NoHooks,
            faults: if fail {
                &FailCommit
            } else {
                &crate::fault::NoFaults
            },
            clock: &NoWait,
            deadline: None,
        };
        let done = block_on(process_window(window, &self.chain, logs, next, to, tip));
        // Bound before the commit, applied only after one.
        if !matches!(done, Ok(Processed::Stored(_))) {
            self.entities[0].1.lock().unwrap().truncate(bound);
        }
        match &done {
            Ok(Processed::Stored(_)) => {
                // Only the blocks this window added: a replayed one is already held.
                let new = self.chain.blocks()[self.held.len()..=to as usize].to_vec();
                self.held.extend(new);
            }
            Ok(Processed::Rewound(resume)) => self.held.truncate(*resume as usize),
            _ => {}
        }
        done
    }

    /// The case the cursor cannot see, pinned by the ignored test below: no stale log sits in a
    /// replaced block, the parent still stands, and the new branch has transfers in the window.
    fn blind(&self, before: &[Block], logs: &[Log], next: u64, to: u64) -> bool {
        let now = self.chain.blocks();
        let moved = |n: u64| before[n as usize].id != now[n as usize].id;
        !moved(next - 1)
            && !logs.iter().any(|l| moved(l.block_number))
            && (next..=to).any(|n| moved(n) && !now[n as usize].txs.is_empty())
    }

    fn apply(&mut self, op: Op) {
        match op {
            Op::Mine(blocks) => self.mine(blocks),
            Op::Reorg(depth, extra) => {
                self.reorg(depth, extra);
            }
            Op::Step(span) => {
                self.sync().unwrap();
                let (next, tip) = (self.last() + 1, self.chain.tip_height());
                if next <= tip {
                    let to = tip.min(next + span - 1);
                    let logs = self.chain.fetch(next, to);
                    let done = self.window(&logs, next, to, tip, false).unwrap();
                    assert_eq!(done, Processed::Stored(logs.len()));
                }
            }
            Op::StaleLogs(span, depth, extra) => {
                self.sync().unwrap();
                let (next, tip) = (self.last() + 1, self.chain.tip_height());
                if next <= tip {
                    let to = tip.min(next + span - 1);
                    let logs = self.chain.fetch(next, to);
                    let before = self.chain.blocks();
                    self.reorg(depth, extra);
                    if !self.blind(&before, &logs, next, to) {
                        self.window(&logs, next, to, tip, false).unwrap();
                    }
                }
            }
            Op::Replay(back, span) => {
                self.sync().unwrap();
                let last = self.last();
                let next = (last + 1).saturating_sub(back).max(1);
                let tip = self.chain.tip_height();
                let to = tip.min(last + span);
                if last > 0 && next <= to {
                    let logs = self.chain.fetch(next, to);
                    let done = self.window(&logs, next, to, tip, false).unwrap();
                    assert!(matches!(done, Processed::Stored(_)), "{done:?}");
                }
            }
            Op::FailedCommit(span) => {
                self.sync().unwrap();
                let (next, tip) = (self.last() + 1, self.chain.tip_height());
                if next <= tip {
                    let to = tip.min(next + span - 1);
                    let logs = self.chain.fetch(next, to);
                    self.window(&logs, next, to, tip, true).unwrap_err();
                }
            }
        }
    }

    /// What must hold between any two transitions, whether or not the chain has moved on.
    fn check(&mut self) {
        let store = &self.store;
        let last = self.last();
        let sealed = store.sealed_through();
        let meta = store.get_meta(LAST_BLOCK_KEY).unwrap();
        assert_eq!(meta.map_or(0, |v| v.parse().unwrap()), last, "cursor");
        assert!(sealed <= last, "sealed {sealed} is past the cursor {last}");
        assert!(sealed >= self.sealed, "the sealed watermark went backwards");
        self.sealed = sealed;

        let chain = self.chain.blocks();
        for (n, (held, now)) in self.held.iter().zip(&chain).enumerate() {
            let left = n as u64 <= sealed && held.id != now.id;
            assert!(!left, "sealed block {n} left the chain");
        }
        for (block, hash) in store.checkpoints_desc().unwrap() {
            assert!(
                block <= last,
                "checkpoint {block} is past the cursor {last}"
            );
            assert_eq!(
                hash,
                Canon::hash(&self.held[block as usize]),
                "checkpoint {block}"
            );
        }

        // Every held row is in exactly one of the two tiers, split at the watermark.
        let rows_in = |from: u64, to: u64| -> usize {
            (from..=to).map(|n| self.held[n as usize].txs.len()).sum()
        };
        let hot: Vec<(u64, String)> = store
            .entities_in_range(0, u64::MAX - 1)
            .unwrap()
            .iter()
            .map(|json| {
                let v: serde_json::Value = serde_json::from_str(json).unwrap();
                (
                    v["block_number"].as_u64().unwrap(),
                    v["block_hash"].as_str().unwrap().to_string(),
                )
            })
            .collect();
        for (block, hash) in &hot {
            assert!(*block > sealed && *block <= last, "hot row at {block}");
            assert_eq!(*hash, Canon::hash(&self.held[*block as usize]));
        }
        assert_eq!(hot.len(), rows_in(sealed + 1, last), "hot rows");
        let manifest = self.shelf.manifest.lock().unwrap();
        let mut cold = 0;
        let mut floor = 0;
        for s in manifest.tables.values().flatten() {
            assert!(s.from_block > floor, "segments overlap at {}", s.from_block);
            assert!(s.to_block <= sealed, "segment past the watermark");
            assert_eq!(s.rows, rows_in(s.from_block, s.to_block), "segment rows");
            floor = s.to_block;
            cold += s.rows;
        }
        assert_eq!(cold, rows_in(0, sealed), "sealed rows");

        self.balances.flush();
        for (i, holder) in HOLDERS.iter().enumerate() {
            let want: i128 = self
                .held
                .iter()
                .flat_map(|b| &b.txs)
                .map(|&(from, to, v)| {
                    let v = i128::from(v);
                    v * i128::from(to == i) - v * i128::from(from == i + 1)
                })
                .sum();
            assert_eq!(self.balances.balance(holder).unwrap_or(0), want, "balance");
        }
        let retracted = self.entities[0].0.lock().unwrap();
        let inserted = self.entities[0].1.lock().unwrap();
        let fed: isize = retracted
            .iter()
            .map(|&(rows, weight, _)| (rows, weight))
            .chain(inserted.iter().copied())
            .map(|(rows, weight)| rows as isize * weight as isize)
            .sum();
        assert_eq!(fed, rows_in(0, last) as isize, "entity net weight");
    }
}

fn blocks(max: usize) -> impl Strategy<Value = Vec<Vec<Tx>>> {
    let tx = (0usize..4, 0usize..3, 1u64..100);
    prop::collection::vec(prop::collection::vec(tx, 0..3), 0..max)
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        3 => blocks(5).prop_map(Op::Mine),
        2 => (1..=DEPTH, blocks(6)).prop_map(|(d, b)| Op::Reorg(d, b)),
        6 => (1u64..6).prop_map(Op::Step),
        1 => (1u64..6, 1..=DEPTH, blocks(3)).prop_map(|(s, d, b)| Op::StaleLogs(s, d, b)),
        1 => (1u64..6, 0u64..4).prop_map(|(b, s)| Op::Replay(b, s)),
        1 => (1u64..6).prop_map(Op::FailedCommit),
    ]
}

#[test]
#[ignore = "#3428: a reorg between an empty log answer and the checkpoint read goes unseen"]
fn a_reorg_after_an_empty_log_answer_is_refused() {
    let mut m = Machine::new(1);
    m.mine([Vec::new()]);
    let logs = m.chain.fetch(1, 1);
    m.reorg(1, vec![vec![(0, 0, 1)]]);
    assert_eq!(m.window(&logs, 1, 1, 1, false).unwrap(), Processed::Refused);
}

proptest! {
    // Each case opens a redb file and fsyncs per commit.
    #![proptest_config(ProptestConfig::with_cases(48))]

    #[test]
    fn every_transition_keeps_the_cursor_checkpoints_and_tiers_consistent(
        seal_span in 1u64..5,
        ops in prop::collection::vec(op(), 1..50),
    ) {
        let mut m = Machine::new(seal_span);
        for op in ops {
            m.apply(op);
            m.check();
        }
        // Left alone, the cursor reaches the tip and holds exactly the canonical chain.
        while m.last() < m.chain.tip_height() {
            m.apply(Op::Step(5));
            m.check();
        }
        m.sync().unwrap();
        m.check();
    }

    /// A fork below the finality depth stops the nest only when it reaches sealed blocks, and then
    /// nothing is touched.
    #[test]
    fn only_a_fork_below_the_sealed_watermark_is_terminal(
        seal_span in 1u64..5,
        ops in prop::collection::vec(op(), 10..40),
        depth in DEPTH + 1..20,
        extra in blocks(3),
    ) {
        let mut m = Machine::new(seal_span);
        for op in ops {
            m.apply(op);
        }
        m.apply(Op::Step(50));
        let fork = m.reorg(depth, extra);
        let sealed = m.store.sealed_through();
        let held = m.held.len();
        match m.sync() {
            Ok(()) => prop_assert!(fork >= sealed, "fork {} below sealed {} went unnoticed", fork, sealed),
            Err(e) => {
                prop_assert!(fork < sealed, "fork {} at or above sealed {}: {e:#}", fork, sealed);
                prop_assert!(crate::fault::is_terminal(&e), "{e:#}");
                prop_assert_eq!(m.held.len(), held);
                prop_assert_eq!(m.store.get_meta(LAST_BLOCK_KEY).unwrap(), Some((held - 1).to_string()));
                prop_assert_eq!(m.store.sealed_through(), sealed);
            }
        }
    }
}

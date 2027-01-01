//! Seal-direct segments are written off the window-fetch task (#3470).
//!
//! A 20,000-row cut is parquet encode, hash and fsync. Doing that on the task that also pulls the
//! next `getLogs` window holds every in-flight fetch behind the disk. The fetch task only detaches
//! a cut and hands it over; one worker seals in the order the cuts were taken, which is the order
//! the manifest fold and the resume watermark both require.

use std::path::{Path, PathBuf};

use anyhow::Result;

/// One detached cut, already taken at a data-determined boundary.
struct SealJob {
    rows: Vec<String>,
    from: u64,
    to: u64,
    /// The end of a seal-direct backfill: provisional whatever its size (#3139).
    tail: bool,
    /// The discovered-child hash a factory cut stamps. `None` on a static nest.
    snapshot: Option<String>,
}

enum SealMsg {
    Cut(SealJob),
    /// The backfill is done. The worker seals what it still holds, then stops.
    Finish,
}

/// The worker's answer to one cut: the block now durable, how many new rows it wrote, or why it failed.
struct SealDone {
    through: u64,
    rows: usize,
    result: Result<()>,
}

/// Hands seal-direct cuts to one worker and reports them durable in the order they were taken.
///
/// One cut may be in flight. The next handoff waits only when that cut is still being written, so
/// a slow seal stalls the *following* handoff, not the window fetch that produced this one, and RSS
/// stays one segment ahead of what is durable. The watermark callback runs on the fetch task, after
/// the worker has fsynced, in cut order. Row counts come back with the cut so nest metrics stay on
/// that task too.
pub(super) struct SealWorker {
    tx: std::sync::mpsc::SyncSender<SealMsg>,
    done: std::sync::mpsc::Receiver<SealDone>,
    handle: Option<std::thread::JoinHandle<()>>,
    /// Cuts handed over and not yet published. A failed join still has to surface their error.
    outstanding: usize,
    /// A cut the worker already refused. Later handoffs must not seal past it.
    failed: Option<anyhow::Error>,
}

impl SealWorker {
    pub(super) fn start(dir: PathBuf) -> Self {
        let (tx, rx) = std::sync::mpsc::sync_channel::<SealMsg>(1);
        let (done_tx, done) = std::sync::mpsc::sync_channel();
        let handle = std::thread::Builder::new()
            .name("seal-direct".into())
            .spawn(move || worker(dir, rx, done_tx))
            .expect("spawn seal-direct worker");
        Self {
            tx,
            done,
            handle: Some(handle),
            outstanding: 0,
            failed: None,
        }
    }

    /// The worker's refusal, if a cut it was writing has already failed.
    ///
    /// A seal used to fail before the next window was pulled. Off the fetch task it can fail while
    /// that window is in flight, and the next pull has to see it before asking for another.
    pub(super) fn failed(&mut self) -> Result<()> {
        self.reap(false).map(|_| ())
    }

    /// Detach `rows` covering `from..=to`.
    ///
    /// Returns `(block, new rows)` for a cut that just became durable, or `None` when this cut is
    /// the one the worker is writing and nothing earlier was waiting. The fetch task is free either
    /// way until the next handoff finds the worker still busy.
    pub(super) fn submit(
        &mut self,
        rows: Vec<String>,
        from: u64,
        to: u64,
        tail: bool,
        snapshot: Option<String>,
    ) -> Result<Option<(u64, usize)>> {
        if let Some(err) = self.failed.take() {
            return Err(err);
        }
        self.send(SealMsg::Cut(SealJob {
            rows,
            from,
            to,
            tail,
            snapshot,
        }))?;
        self.outstanding += 1;
        self.reap(false)
    }

    /// Seal everything still queued and join the worker. Each finished cut is `(block, new rows)`.
    pub(super) fn finish(&mut self) -> Result<Vec<(u64, usize)>> {
        self.send(SealMsg::Finish)?;
        let done = self.reap(true)?;
        self.join()?;
        Ok(done)
    }

    fn send(&self, msg: SealMsg) -> Result<()> {
        self.tx.send(msg).map_err(|_| {
            anyhow::anyhow!("seal-direct worker stopped before its cut was handed over")
        })
    }

    /// Collect completed cuts. `wait_all` blocks until the worker has stopped; otherwise one
    /// completion is taken when a second cut is already queued, so the channel stays depth one.
    fn reap(&mut self, wait_all: bool) -> Result<Vec<(u64, usize)>> {
        let mut out = Vec::new();
        loop {
            if self.outstanding == 0 {
                return Ok(out);
            }
            let ready = if wait_all || self.outstanding > 1 {
                Some(self.done.recv().map_err(|_| {
                    anyhow::anyhow!("seal-direct worker stopped before its cut was durable")
                })?)
            } else {
                match self.done.try_recv() {
                    Ok(done) => Some(done),
                    Err(std::sync::mpsc::TryRecvError::Empty) => None,
                    Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                        anyhow::bail!("seal-direct worker stopped before its cut was durable")
                    }
                }
            };
            let Some(done) = ready else {
                return Ok(out);
            };
            self.outstanding -= 1;
            if let Err(err) = done.result {
                self.failed = Some(err);
                // The worker has stopped sealing. Dropping the rest of the queue is the caller's
                // finish; here we only refuse to publish a watermark past the failure.
                return Err(self
                    .failed
                    .take()
                    .unwrap_or_else(|| anyhow::anyhow!("seal-direct worker failed")));
            }
            out.push((done.through, done.rows));
            if !wait_all {
                return Ok(out);
            }
        }
    }

    fn join(&mut self) -> Result<()> {
        if let Some(handle) = self.handle.take() {
            handle
                .join()
                .map_err(|_| anyhow::anyhow!("seal-direct worker panicked"))?;
        }
        Ok(())
    }
}

impl Drop for SealWorker {
    fn drop(&mut self) {
        // A backfill that returned early still has to stop the thread. Finish was already sent on
        // the success path; a second one fails the send and the worker is already gone.
        let _ = self.tx.send(SealMsg::Finish);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

/// Block until every cut handed over is durable, publishing each watermark in order.
///
/// The success path already does this inside `finish`. A fetch that fails after a handoff used to
/// return with the worker still writing, and the caller then resumed from a watermark the segment
/// had not reached yet.
pub(super) fn seal_worker_drain(
    sealer: &mut SealWorker,
    metrics: Option<&crate::metrics::NestMetrics>,
    on_seal: &mut impl FnMut(u64) -> Result<()>,
) -> Result<()> {
    // Finish first: `reap(true)` waits until the worker stops, and it only stops on this message.
    sealer.send(SealMsg::Finish)?;
    for (sealed_to, rows) in sealer.reap(true)? {
        super::publish_worker_seal(metrics, on_seal, sealed_to, rows)?;
    }
    Ok(())
}

fn worker(
    dir: PathBuf,
    rx: std::sync::mpsc::Receiver<SealMsg>,
    done: std::sync::mpsc::SyncSender<SealDone>,
) {
    while let Ok(msg) = rx.recv() {
        match msg {
            SealMsg::Finish => break,
            SealMsg::Cut(job) => {
                let through = job.to;
                let (rows, result) = match seal_one(&dir, &job) {
                    Ok(n) => (n, Ok(())),
                    Err(e) => (0, Err(e)),
                };
                let failed = result.is_err();
                if done.send(SealDone { through, rows, result }).is_err() || failed {
                    // A refused cut is the last one. Sealing another would race the caller's
                    // decision to stop, and the channel is depth one, so the next handoff is what
                    // observes the refusal.
                    break;
                }
            }
        }
    }
}

fn seal_one(dir: &Path, job: &SealJob) -> Result<usize> {
    // A test holds the seal here to prove the next window fetch is not behind it (#3470).
    #[cfg(test)]
    hold_seal_for_test();
    let sealed = if job.tail {
        crate::seal::seal_tail_with_snapshot(
            dir,
            &job.rows,
            job.from,
            job.to,
            job.snapshot.as_deref(),
        )
    } else {
        crate::seal::seal_range_with_snapshot(
            dir,
            &job.rows,
            job.from,
            job.to,
            job.snapshot.as_deref(),
        )
    }?;
    Ok(sealed.map_or(0, |s| s.rows))
}

/// Set while a test wants `seal_one` to block until [`release_seal_hold`] runs.
#[cfg(test)]
fn seal_hold() -> &'static (std::sync::Mutex<bool>, std::sync::Condvar) {
    static HOLD: std::sync::OnceLock<(std::sync::Mutex<bool>, std::sync::Condvar)> =
        std::sync::OnceLock::new();
    HOLD.get_or_init(|| (std::sync::Mutex::new(false), std::sync::Condvar::new()))
}

#[cfg(test)]
fn hold_seal_for_test() {
    let (lock, cv) = seal_hold();
    let mut held = lock.lock().unwrap();
    while *held {
        held = cv.wait(held).unwrap();
    }
}

/// The next seal blocks in `seal_one` until [`release_seal_hold`].
#[cfg(test)]
pub(super) fn arm_seal_hold() {
    let (lock, _) = seal_hold();
    *lock.lock().unwrap() = true;
}

/// Let a seal blocked in `seal_one` finish.
#[cfg(test)]
pub(super) fn release_seal_hold() {
    let (lock, cv) = seal_hold();
    *lock.lock().unwrap() = false;
    cv.notify_all();
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #3470: a cut handed to the worker does not hold the caller. The caller is the task that
    /// pulls the next window, so a seal that blocks must leave that pull free.
    #[test]
    fn a_blocked_seal_does_not_hold_the_next_handoff() {
        let dir = tempfile::tempdir().unwrap();
        arm_seal_hold();
        let mut worker = SealWorker::start(dir.path().to_path_buf());
        let row = r#"{"table":"transfer","block_number":1,"log_index":0}"#.to_string();
        let started = std::time::Instant::now();
        let published = worker
            .submit(vec![row], 1, 1, false, None)
            .expect("the handoff itself must succeed while the seal is still writing");
        assert!(
            started.elapsed() < std::time::Duration::from_millis(500),
            "the handoff waited for the seal: {:?}",
            started.elapsed()
        );
        assert!(published.is_none(), "nothing earlier was in flight");
        assert_eq!(worker.outstanding, 1, "the cut is on the worker, not written yet");
        release_seal_hold();
        let done = worker.finish().unwrap();
        assert_eq!(done, vec![(1, 1)]);
        let manifest = crate::seal::load_manifest(dir.path()).unwrap();
        assert_eq!(manifest.tables["transfer"][0].to_block, 1);
    }

    /// A seal the worker refuses is the backfill's error, and no watermark is published for it.
    #[test]
    fn a_seal_the_worker_refuses_fails_the_finish() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("not-a-nest");
        std::fs::write(&file, b"x").unwrap();
        let mut worker = SealWorker::start(file);
        let row = r#"{"table":"transfer","block_number":1,"log_index":0}"#.to_string();
        worker
            .submit(vec![row], 1, 1, false, None)
            .expect("the handoff does not wait to learn the seal failed");
        let err = worker
            .finish()
            .expect_err("finish waits for the cut in flight, and that cut failed");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("not-a-nest"),
            "the refusal must name the path, got {msg}"
        );
    }
}

use super::*;

struct History {
    topics: Vec<String>,
    requests: std::sync::Mutex<Vec<(u64, Vec<String>)>>,
    interrupt: bool,
}

#[async_trait::async_trait]
impl Source for History {
    async fn tip(&self) -> Result<u64> {
        Ok(2001)
    }
    async fn block_hash(&self, _: u64) -> Result<Option<String>> {
        Ok(Some("0xbh".into()))
    }
    async fn block_timestamps(
        &self,
        blocks: &[u64],
    ) -> Result<std::collections::HashMap<u64, u64>> {
        Ok(blocks.iter().map(|&b| (b, b * 10)).collect())
    }
    async fn logs(&self, filter: &LogFilter, from: u64, to: u64) -> Result<Vec<crate::rpc::Log>> {
        self.requests
            .lock()
            .unwrap()
            .push((from, filter.topic0s().to_vec()));
        if filter.topic0s().len() > 1 && to - from >= 500 {
            anyhow::bail!("query returned more than 10000 results");
        }
        if self.interrupt && from > 1 {
            anyhow::bail!("interrupted replay")
        }
        let mut logs = vec![];
        for b in [1, 1001, 2001] {
            for (i, t) in self.topics.iter().enumerate() {
                if (from..=to).contains(&b) && filter.topic0s().contains(t) {
                    let mut l = transfer_log(b, i as u64);
                    l.topics[0] = t.clone();
                    logs.push(l);
                }
            }
        }
        Ok(logs)
    }
}

async fn replay_case(interrupt: bool) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let full = tempfile::tempdir()?;
    let addr = transfer_log(1, 0).address;
    let event = r#"{"type":"event","name":"Transfer","inputs":[{"name":"from","type":"address","indexed":true},{"name":"to","type":"address","indexed":true},{"name":"value","type":"uint256","indexed":false}],"anonymous":false}"#;
    let abi = format!("[{event},{}]", event.replace("Transfer", "Approval"));
    let mut both = build_test_nest_with(full.path(), &addr, &abi, "start_block=1").await;
    let mut one = build_test_nest_with(
        dir.path(),
        &addr,
        &abi,
        "start_block=1\nevents=['Transfer']",
    )
    .await;
    let topics = vec![
        nest_topic0(&both, "tok__transfer"),
        nest_topic0(&both, "tok__approval"),
    ];
    let history = |interrupt| {
        Arc::new(History {
            topics: topics.clone(),
            requests: Default::default(),
            interrupt,
        })
    };
    let reference = history(false);
    for nest in [&mut one, &mut both] {
        let tape = if nest.topic0s.len() == 2 {
            reference.clone()
        } else {
            history(false)
        };
        nest.store.set_meta(START_BLOCK_KEY, "1")?;
        nest.seal_span = 100_000;
        for start in (1..=2001).step_by(1000) {
            let end = (start + 999).min(2001);
            let filter = LogFilter::new(&nest.addresses, &nest.topic0s).unwrap();
            let logs = fetch_logs_splitting(tape.as_ref(), &filter, start, end).await?;
            nest.process_window(tape.as_ref(), &logs, start, end, 2001)
                .await?;
        }
    }
    let store = one.store.clone();
    let old = store.entities_in_range(1, 2001)?;
    assert_eq!(old.len(), 3);
    let id = store.get_meta(REGISTRY_KEY)?;
    drop(one);
    let mut cfg = Config::load(dir.path())?;
    cfg.contracts[0].events.clear();
    let restart = |tape: Arc<History>, cfg: Config| {
        let path = dir.path().to_owned();
        let db = store.clone();
        async move {
            let source: Arc<dyn Source> = tape;
            let (_, _, worker, _) = build_nest(
                &source,
                path,
                &cfg,
                None,
                false,
                None,
                Some(db),
                serve::new_sql_gate(),
            )
            .await?;
            if let Some(w) = worker {
                w.abort();
            }
            Ok::<_, anyhow::Error>(())
        }
    };
    for change in 0..4 {
        let mut bad = Config::load(dir.path())?;
        let mut extra = bad.contracts[0].clone();
        extra.alias = "other".into();
        extra.address = "0x1111111111111111111111111111111111111111".into();
        bad.contracts[0].events.clear();
        match change {
            0 => bad.contracts[0].start_block = Some(2),
            1 => bad.contracts[0].address = extra.address,
            2 => bad.contracts.push(extra),
            _ => bad.contracts[0].events = vec!["Approval".into()],
        }
        let err = restart(history(false), bad).await.unwrap_err();
        assert!(
            format!("{err:#}").contains("different decode registry"),
            "{err:#}"
        );
        assert_eq!(store.entities_in_range(1, 2001)?, old);
        assert_eq!(store.get_meta(REGISTRY_KEY)?, id);
    }
    let path = dir.path().join("abis/tok.json");
    for changed in [
        abi.replacen("value", "amount", 1),
        abi.replacen("true", "false", 1),
    ] {
        std::fs::write(&path, changed)?;
        let mut bad = Config::load(dir.path())?;
        bad.contracts[0].events.clear();
        let err = restart(history(false), bad).await.unwrap_err();
        assert!(
            format!("{err:#}").contains("different decode registry"),
            "{err:#}"
        );
        assert_eq!(store.entities_in_range(1, 2001)?, old);
        assert_eq!(store.get_meta(REGISTRY_KEY)?, id);
    }
    std::fs::write(path, abi)?;
    let segment = || -> Result<Vec<u8>> {
        let m = seal::load_manifest(dir.path())?;
        let seg = &m.tables["tok__transfer"][0];
        Ok(std::fs::read(seal::segment_path(
            dir.path(),
            &seg.file,
            &seg.hash,
        ))?)
    };
    let mut before = vec![];
    if interrupt {
        for (root, db) in [(dir.path(), &store), (full.path(), &both.store)] {
            seal::seal_range(root, &db.entities_in_range(1, 1000)?, 1, 1000)?;
            db.prune_and_set_meta(1, 1000, SEALED_THROUGH_KEY, "1000")?;
        }
        before = segment()?;
        let err = restart(history(true), cfg).await.unwrap_err();
        assert!(format!("{err:#}").contains("interrupted replay"), "{err:#}");
        assert_eq!(store.get_meta(REGISTRY_KEY)?, id);
        assert!(refuse_unfinished_backfill(dir.path(), Some(store.as_ref())).is_err());
        // The store is held here, as by a running `dev`, so only the marker file can say.
        assert!(refuse_unfinished_backfill(dir.path(), None).is_err());
        assert!(seal::load_manifest(dir.path())?
            .tables
            .contains_key("tok__approval"));
        cfg = Config::load(dir.path())?;
        cfg.contracts[0].events.clear();
    }
    let tape = history(false);
    restart(tape.clone(), cfg).await?;
    assert_ne!(store.get_meta(REGISTRY_KEY)?, id);
    refuse_unfinished_backfill(dir.path(), Some(store.as_ref()))?;
    refuse_unfinished_backfill(dir.path(), None)?;
    let rows = store.entities_in_range(1, 2001)?;
    if interrupt {
        assert_eq!(segment()?, before);
        for schema in both.registry.schema() {
            let cold = |root: &Path| -> Result<Vec<_>> {
                Ok(seal::read_table_rows(root, &schema)?
                    .iter()
                    .map(|r| r.to_json())
                    .collect())
            };
            assert_eq!(cold(dir.path())?, cold(full.path())?);
        }
        assert_eq!(rows.len(), 4);
    } else {
        assert_eq!(rows.len(), 6);
        assert!(old.iter().all(|r| rows.contains(r)));
    }
    assert_eq!(rows, both.store.entities_in_range(1, 2001)?);
    let requests = tape.requests.lock().unwrap();
    assert_eq!(requests[0].0, if interrupt { 1001 } else { 1 });
    assert!(requests.iter().all(|(_, ts)| ts == &topics[1..]));
    assert!(requests.len() < reference.requests.lock().unwrap().len());
    drop(requests);
    Ok(())
}

#[tokio::test]
async fn additive_restart() -> Result<()> {
    replay_case(false).await
}
#[tokio::test]
async fn additive_recovery() -> Result<()> {
    replay_case(true).await
}

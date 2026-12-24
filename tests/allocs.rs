//! Allocation ceilings for the per-event and per-block hot paths (#3423).
//!
//! Its own test binary, so the counting allocator reaches nothing else, with a single test, because
//! the counters are process-wide.

use nuthatch_core::factory::{ChildEntry, ChildRegistry, FactorySet};
use nuthatch_core::window::{decode_window, l1_block_rows, WindowBlockData};
use nuthatch_decode::registry::{
    block_row, l1_block_row, ContractSpec, DecodeRegistry, TemplateSpec,
};
use nuthatch_decode::rpc::Log;
use serde_json::json;
use stats_alloc::{Region, StatsAlloc, INSTRUMENTED_SYSTEM};
use std::alloc::System;
use std::collections::HashMap;
use std::hint::black_box;

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

/// (allocations, bytes) of one call after a warm-up. The least of several samples, so that the test
/// harness allocating on another thread cannot fail it. Panics if a call keeps anything it allocated
/// once its result is dropped.
fn measure<T>(name: &str, mut f: impl FnMut() -> T) -> (usize, usize) {
    drop(black_box(f()));
    let (count, bytes, retained) = (0..5)
        .map(|_| {
            let region = Region::new(GLOBAL);
            drop(black_box(f()));
            let s = region.change();
            (
                s.allocations + s.reallocations,
                s.bytes_allocated,
                s.bytes_allocated.abs_diff(s.bytes_deallocated),
            )
        })
        .min()
        .unwrap();
    println!("{name}: {count} allocations, {bytes} bytes");
    assert_eq!(retained, 0, "{name} kept {retained} bytes after returning");
    (count, bytes)
}

/// `assert_allocs!(ceiling, name, call)`.
macro_rules! assert_allocs {
    ($max:expr, $name:expr, $call:expr) => {{
        let (count, _) = measure($name, || $call);
        if count > $max {
            OVER.with(|o| {
                o.borrow_mut()
                    .push(format!("{}: {count} allocations, ceiling {}", $name, $max))
            });
        }
    }};
}

thread_local! {
    static OVER: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
}

const TOKEN: &str = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48";
const CHILD: &str = "0x1111111111111111111111111111111111111111";
const STRANGER: &str = "0x2222222222222222222222222222222222222222";
const TRANSFER: &str = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef";
const UNKNOWN_TOPIC: &str = "0x00000000000000000000000000000000000000000000000000000000000000ff";

fn abi() -> alloy_json_abi::JsonAbi {
    serde_json::from_value(
        json!([{"type":"event","name":"Transfer","anonymous":false,"inputs":[
        {"name":"from","type":"address","indexed":true},
        {"name":"to","type":"address","indexed":true},
        {"name":"value","type":"uint256","indexed":false}]}]),
    )
    .unwrap()
}

fn log(address: &str, topic0: &str, log_index: u64) -> Log {
    let word = |b: &str| format!("0x{:0>64}", b);
    Log {
        address: address.into(),
        topics: vec![topic0.into(), word(&"a".repeat(40)), word(&"b".repeat(40))],
        data: word("de0b6b3a7640000"),
        block_number: 100,
        block_hash: word("abc"),
        tx_hash: word("def"),
        log_index,
        tx_index: Some(1),
    }
}

#[test]
fn hot_paths_stay_within_their_allocation_ceilings() {
    let registry = DecodeRegistry::build_with_templates(
        vec![ContractSpec {
            alias: "usdc".into(),
            address: TOKEN.parse().unwrap(),
            abi: abi(),
            events: vec![],
        }],
        vec![TemplateSpec {
            name: "pool".into(),
            abi: abi(),
            events: vec![],
        }],
    )
    .unwrap();

    // Per-event decode. A miss is the common case on a topic0-only fetch.
    let hit = log(TOKEN, TRANSFER, 0);
    let other_topic = log(TOKEN, UNKNOWN_TOPIC, 0);
    let other_emitter = log(STRANGER, TRANSFER, 0);
    let child = log(CHILD, TRANSFER, 0);
    assert!(registry.decode(&hit).unwrap().is_some());
    assert!(registry.decode_child(&child, "pool").unwrap().is_some());
    assert_allocs!(
        0,
        "decode, unknown topic0",
        registry.decode(&other_topic).unwrap()
    );
    assert_allocs!(
        0,
        "decode, unknown emitter",
        registry.decode(&other_emitter).unwrap()
    );
    assert_allocs!(0, "alias_of", registry.alias_of(&hit).is_some());
    assert_allocs!(
        0,
        "decode_child, unknown topic0",
        registry.decode_child(&other_topic, "pool").unwrap()
    );
    // Not 0: a `DecodedRow` owns its strings. 8 are the row's (table, `params`, 3 column names,
    // block_hash, tx_hash, address) and 3 are alloy's decoded values.
    assert_allocs!(
        11,
        "decode, Transfer",
        registry.decode(&hit).unwrap().unwrap()
    );
    assert_allocs!(
        11,
        "decode_child, Transfer",
        registry.decode_child(&child, "pool").unwrap().unwrap()
    );

    // Block to row. Every allocation left is a field the returned `DecodedRow` owns.
    let header = json!({
        "hash": format!("0x{}", "ab".repeat(32)),
        "parentHash": format!("0x{}", "cd".repeat(32)),
        "miner": TOKEN,
        "gasUsed": "0x5208", "gasLimit": "0x1c9c380", "baseFeePerGas": "0x7",
        "size": "0x200", "timestamp": "0x65000000", "l1BlockNumber": "0x10",
        "transactions": [],
    });
    assert_allocs!(
        13,
        "block_row",
        block_row(100, &header, true, false).unwrap()
    );
    assert_allocs!(
        5,
        "l1_block_row",
        l1_block_row(100, &header, true, false).unwrap()
    );

    // The row's 5, and for the batch the block list and the returned `Vec`.
    let l1 = DecodeRegistry::build(vec![]).unwrap().with_l1_blocks(true);
    let rows = vec![registry.decode(&hit).unwrap().unwrap()];
    let data = WindowBlockData {
        timestamps: HashMap::new(),
        headers: None,
        l1_headers: HashMap::from([(100, header.clone())]),
    };
    assert_allocs!(
        7,
        "l1_block_rows, 1 block",
        l1_block_rows(&l1, &rows, &data).unwrap()
    );

    // Stored row decode. Not 0: the row is stored as JSON, so it is parsed into a `Value` tree and
    // then copied into the row (#3426 is the typed form).
    let stored = vec![rows[0].to_json().to_string()];
    let schema = registry.schema();
    assert_allocs!(
        41,
        "decode_stored_rows, 1 row",
        nuthatch_core::feed::decode_stored_rows(&schema, &stored).unwrap()
    );

    // A factory window: a log that routes nowhere costs nothing, however many there are. That covers
    // both the child lookup (the template name is borrowed, not cloned) and the miss set.
    let factory = FactorySet::default();
    let mut children = ChildRegistry::new();
    children.insert(ChildEntry {
        template: "pool".into(),
        address: CHILD.into(),
        discovered_block: 1,
        discovered_log_index: 0,
        discovered_timestamp: 0,
        parent_address: TOKEN.into(),
        depth: 1,
    });
    let ts = HashMap::new();
    for (name, address) in [("known child", CHILD), ("unknown address", STRANGER)] {
        let window =
            |n: u64| -> Vec<Log> { (0..n).map(|i| log(address, UNKNOWN_TOPIC, i)).collect() };
        let (few, many) = (window(100), window(200));
        let run = |logs: &[Log]| decode_window(&registry, Some(&factory), &children, logs, &ts);
        let (a, _) = measure(&format!("decode_window, 100 logs, {name}"), || run(&few));
        let (b, _) = measure(&format!("decode_window, 200 logs, {name}"), || run(&many));
        if b != a {
            OVER.with(|o| {
                o.borrow_mut().push(format!(
                    "decode_window, {name}: {a} for 100 logs, {b} for 200"
                ))
            });
        }
    }

    OVER.with(|o| assert!(o.borrow().is_empty(), "{:#?}", o.borrow()));
}

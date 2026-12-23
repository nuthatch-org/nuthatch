//! Allocation budgets for the decode hot paths (#3423). A binary of its own, so the counting
//! allocator reaches no other test. One `#[test]`, because the counter is process-wide.

use alloy_json_abi::JsonAbi;
use alloy_primitives::Address;
use nuthatch_core::feed::decode_stored_rows;
use nuthatch_core::window::{l1_block_rows, WindowBlockData};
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

/// The fewest allocations and reallocations `call` makes once warm. The minimum, so that the test
/// harness's own threads cannot inflate it.
fn allocs<T>(mut call: impl FnMut() -> T) -> usize {
    black_box(call());
    (0..8)
        .map(|_| {
            let region = Region::new(GLOBAL);
            let out = black_box(call());
            let change = region.change();
            drop(out);
            change.allocations + change.reallocations
        })
        .min()
        .unwrap()
}

macro_rules! assert_allocs {
    ($budget:expr, $call:expr) => {{
        let got = allocs(|| $call);
        assert!(
            got <= $budget,
            "`{}` made {got} allocations per call, budget {}",
            stringify!($call),
            $budget
        );
    }};
}

fn abi() -> JsonAbi {
    serde_json::from_value(json!([{
        "type": "event", "name": "Transfer", "anonymous": false,
        "inputs": [
            {"name": "from", "type": "address", "indexed": true},
            {"name": "to", "type": "address", "indexed": true},
            {"name": "value", "type": "uint256", "indexed": false}
        ]
    }]))
    .unwrap()
}

fn word(byte: &str) -> String {
    format!("0x{}", byte.repeat(32))
}

#[test]
fn hot_paths_stay_within_their_allocation_budgets() {
    let token = Address::repeat_byte(0xab);
    let registry = DecodeRegistry::build_with_templates(
        vec![ContractSpec {
            alias: "token".into(),
            address: token,
            abi: abi(),
            events: Vec::new(),
        }],
        vec![TemplateSpec {
            name: "pool".into(),
            abi: abi(),
            events: Vec::new(),
        }],
    )
    .unwrap()
    .with_l1_blocks(true);
    let log = Log {
        address: format!("{token:?}"),
        topics: vec![
            format!("{:?}", registry.topic0s()[0]),
            word("00"),
            word("00"),
        ],
        data: word("01"),
        block_number: 7,
        block_hash: word("aa"),
        tx_hash: word("bb"),
        log_index: 3,
        tx_index: Some(1),
    };
    let stranger = Log {
        address: format!("{:?}", Address::repeat_byte(0x22)),
        ..log.clone()
    };
    let unknown = Log {
        topics: vec![word("cc")],
        ..log.clone()
    };
    let row = registry.decode(&log).unwrap().expect("the log decodes");
    assert!(registry.decode_child(&log, "pool").unwrap().is_some());

    assert_eq!(row.address, format!("0x{}", "ab".repeat(20)));

    // A log nobody decodes is free.
    assert_allocs!(0, registry.decode(&stranger).unwrap());
    assert_allocs!(0, registry.decode(&unknown).unwrap());
    assert_allocs!(0, registry.decode_child(&unknown, "pool").unwrap());
    assert_allocs!(0, registry.decode_child(&log, "nobody").unwrap());

    // Not 0: a `DecodedRow` owns its table, three column names, two hashes, address and `params`
    // (8). The other 4 are the data bytes and the vectors alloy decodes into.
    assert_allocs!(12, registry.decode(&log).unwrap());
    assert_allocs!(12, registry.decode_child(&log, "pool").unwrap());

    let header = json!({
        "hash": word("aa"), "parentHash": word("ab"), "miner": format!("{token:?}"),
        "gasUsed": "0x1", "gasLimit": "0x2", "baseFeePerGas": "0x3", "size": "0x4",
        "timestamp": "0x64", "l1BlockNumber": "0x10", "transactions": [],
    });
    // Not 0: the owned row. Table, `params`, eight column names, the parent hash's bytes and the
    // block hash twice (`block_hash` and `tx_hash`).
    assert_allocs!(13, block_row(7, &header, true, false).unwrap());
    // Not 0: table, `params`, its one column name and the block hash twice.
    assert_allocs!(5, l1_block_row(7, &header, true, false).unwrap());

    let rows: Vec<_> = (7..10)
        .map(|block_number| {
            let mut row = row.clone();
            row.block_number = block_number;
            row
        })
        .collect();
    let data = WindowBlockData {
        timestamps: HashMap::new(),
        headers: None,
        l1_headers: (7..10).map(|b| (b, header.clone())).collect(),
    };
    // Not 0: 5 per block as `l1_block_row`, then the block list and the returned vector.
    assert_allocs!(3 * 5 + 2, l1_block_rows(&registry, &rows, &data).unwrap());
    let without = DecodeRegistry::build(Vec::new()).unwrap();
    assert_allocs!(0, l1_block_rows(&without, &rows, &data).unwrap());

    let schema = registry.schema();
    let stored = vec![row.to_json().to_string()];
    assert_allocs!(0, decode_stored_rows(&schema, &[]).unwrap());
    // Not 0: the row is parsed into a `serde_json::Value` tree (every key and string owned, plus the
    // map) before being copied into a `DecodedRow`. Removing that takes a borrowed deserialiser.
    assert_allocs!(49, decode_stored_rows(&schema, &stored).unwrap());
}

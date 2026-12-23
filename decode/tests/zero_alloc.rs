//! Allocation budgets for the per-log and per-header paths (#3423).
//!
//! A path that owns nothing afterwards is held at zero. A path that returns owned strings cannot
//! be, so it is held at what that output costs today: lower a ceiling when you earn it.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::hint::black_box;

use alloy_dyn_abi::DynSolValue;
use alloy_json_abi::JsonAbi;
use alloy_primitives::{Address, B256, I256, U256};
use nuthatch_decode::registry::{
    block_row, l1_block_row, value_from_dynsol, Column, ContractSpec, DecodeRegistry, StorageKind,
    TemplateSpec,
};
use nuthatch_decode::rpc::Log;
use serde_json::{json, Value as Json};

thread_local! {
    // Per thread, so the harness and sibling tests do not count against each other. `const` so
    // that reading it from inside the allocator never allocates.
    static ALLOCATIONS: Cell<u64> = const { Cell::new(0) };
}

struct Counting;

impl Counting {
    fn count() {
        let _ = ALLOCATIONS.try_with(|n| n.set(n.get() + 1));
    }
}

// SAFETY: every call is forwarded to `System` unchanged; only a counter is touched besides.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        Self::count();
        System.alloc(layout)
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        Self::count();
        System.alloc_zeroed(layout)
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        Self::count();
        System.realloc(ptr, layout, new_size)
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        System.dealloc(ptr, layout)
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// How many times `f` asks the allocator for memory on this thread. The result is dropped after
/// the count is read.
fn allocations<T>(f: impl FnOnce() -> T) -> u64 {
    let before = ALLOCATIONS.get();
    let out = black_box(f());
    let after = ALLOCATIONS.get();
    drop(out);
    after - before
}

const TOKEN: &str = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48";
const OTHER: &str = "0x000000000000000000000000000000000000dead";
const TRANSFER: &str = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef";
const UNKNOWN: &str = "0x1111111111111111111111111111111111111111111111111111111111111111";

fn registry() -> DecodeRegistry {
    let abi: JsonAbi = serde_json::from_str(
        r#"[{"type":"event","name":"Transfer","anonymous":false,"inputs":[
            {"name":"from","type":"address","indexed":true},
            {"name":"to","type":"address","indexed":true},
            {"name":"value","type":"uint256","indexed":false}]}]"#,
    )
    .unwrap();
    DecodeRegistry::build_with_templates(
        vec![ContractSpec {
            alias: "usdc".into(),
            address: TOKEN.parse().unwrap(),
            abi: abi.clone(),
            events: Vec::new(),
        }],
        vec![TemplateSpec {
            name: "pool".into(),
            abi,
            events: Vec::new(),
        }],
    )
    .unwrap()
}

fn rpc_log(address: &str, topic0: &str) -> Json {
    let word = |last: &str| format!("0x{last:0>64}");
    json!({
        "address": address,
        "topics": [topic0, word("a1"), word("b2")],
        "data": word("f4240"),
        "blockNumber": "0x121eac0",
        "blockHash": word("cc"),
        "transactionHash": word("dd"),
        "transactionIndex": "0x3",
        "logIndex": "0x7",
    })
}

fn log(address: &str, topic0: &str) -> Log {
    Log::from_rpc(&rpc_log(address, topic0)).unwrap()
}

#[test]
fn the_counter_sees_an_allocation() {
    assert_eq!(allocations(|| Vec::<u8>::with_capacity(8)), 1);
    assert_eq!(allocations(|| 1u64), 0);
}

#[test]
fn a_log_nobody_decodes_costs_no_allocation() {
    let reg = registry();
    let unknown_event = log(TOKEN, UNKNOWN);
    let unknown_emitter = log(OTHER, TRANSFER);

    for l in [&unknown_event, &unknown_emitter] {
        assert!(reg.decode(l).unwrap().is_none());
        assert_eq!(allocations(|| reg.decode(l)), 0, "decode");
        assert_eq!(allocations(|| reg.alias_of(l)), 0, "alias_of");
    }
    assert!(reg.decode_child(&unknown_event, "pool").unwrap().is_none());
    assert_eq!(allocations(|| reg.decode_child(&unknown_event, "pool")), 0);
    assert!(reg
        .decode_child(&unknown_emitter, "vault")
        .unwrap()
        .is_none());
    assert_eq!(
        allocations(|| reg.decode_child(&unknown_emitter, "vault")),
        0
    );
}

#[test]
fn matching_a_log_to_its_contract_costs_no_allocation() {
    let reg = registry();
    let l = log(TOKEN, TRANSFER);
    assert_eq!(reg.alias_of(&l), Some("usdc"));
    assert_eq!(allocations(|| reg.alias_of(&l)), 0);
}

#[test]
fn a_scalar_param_converts_without_allocating() {
    let cases = [
        (StorageKind::Address, DynSolValue::Address(Address::ZERO)),
        (StorageKind::Bool, DynSolValue::Bool(true)),
        (StorageKind::U64, DynSolValue::Uint(U256::MAX, 64)),
        (StorageKind::Word16, DynSolValue::Uint(U256::MAX, 128)),
        (StorageKind::Word32, DynSolValue::Uint(U256::MAX, 256)),
        (StorageKind::I64, DynSolValue::Int(I256::MINUS_ONE, 64)),
        (StorageKind::Word16, DynSolValue::Int(I256::MINUS_ONE, 128)),
        (StorageKind::Word32, DynSolValue::Int(I256::MINUS_ONE, 256)),
        (StorageKind::Hash32, DynSolValue::FixedBytes(B256::ZERO, 32)),
    ];
    for (kind, dv) in cases {
        let col = Column {
            name: "v".into(),
            sol_type: String::new(),
            kind,
            indexed: false,
            components: Vec::new(),
        };
        assert_eq!(allocations(|| value_from_dynsol(&dv, &col)), 0, "{dv:?}");
    }
}

#[test]
fn reading_a_log_off_the_wire_stays_within_budget() {
    let wire = rpc_log(TOKEN, TRANSFER);
    // The topics vector, its three strings, and address, data, block hash and tx hash.
    let n = allocations(|| Log::from_rpc(&wire));
    assert!(n <= 8, "Log::from_rpc allocated {n} times");
}

/// One ERC-20 `Transfer`: alloy's decoded values and our own topics, data, params and strings.
const TRANSFER_DECODE: u64 = 18;

#[test]
fn decoding_a_transfer_stays_within_budget() {
    let reg = registry();
    let l = log(TOKEN, TRANSFER);
    assert!(reg.decode(&l).unwrap().is_some());

    let one = allocations(|| reg.decode(&l));
    assert!(one <= TRANSFER_DECODE, "decode allocated {one} times");
    // Nothing is cached or grown between logs, so a window costs exactly its rows.
    let many = allocations(|| {
        for _ in 0..1_000 {
            black_box(reg.decode(&l).unwrap());
        }
    });
    assert_eq!(many, one * 1_000);
}

fn header() -> Json {
    let word = format!("0x{:0>64}", "ab");
    json!({
        "hash": word,
        "parentHash": word,
        "miner": TOKEN,
        "gasUsed": "0x5208",
        "gasLimit": "0x1c9c380",
        "baseFeePerGas": "0x7",
        "size": "0x220",
        "timestamp": "0x64",
        "l1BlockNumber": "0x10",
        "transactions": [word, word],
    })
}

#[test]
fn converting_a_header_to_a_block_row_stays_within_budget() {
    let h = header();
    assert!(block_row(5, &h, true, false).is_some());
    // The table, the params vector and its eight names, the parent hash, and the block hash twice.
    let n = allocations(|| block_row(5, &h, true, false));
    assert!(n <= 13, "block_row allocated {n} times");

    assert!(l1_block_row(5, &h, true, false).is_some());
    // The table, the params vector and its one name, and the block hash twice.
    let n = allocations(|| l1_block_row(5, &h, true, false));
    assert!(n <= 5, "l1_block_row allocated {n} times");
}

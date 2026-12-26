//! Harness around the flat kernel and Nuthatch's release decoder.

// The kernel is written for two compilers, so it keeps the plain spellings both accept.
#[allow(
    clippy::needless_lifetimes,
    clippy::manual_is_multiple_of,
    clippy::needless_range_loop,
    clippy::manual_range_contains
)]
#[path = "../../kernel/flat.rs"]
pub mod flat;
#[allow(clippy::needless_range_loop)]
#[path = "../../kernel/io.rs"]
pub mod io;
pub use io::{index_corpus, parse_registry};

#[cfg(feature = "blood-decode")]
pub mod ffi;

use alloy_json_abi::JsonAbi;
use flat::Entry;
use flat::LogRef;
use nuthatch_decode::registry::{ContractSpec, DecodeRegistry, DecodedRow, Value};
use nuthatch_decode::rpc::Log;

pub const ORDER_ABI: &str = r#"[{"type":"event","name":"OrderFilled","anonymous":false,"inputs":[
{"name":"orderHash","type":"bytes32","indexed":true},
{"name":"maker","type":"address","indexed":true},
{"name":"taker","type":"address","indexed":true},
{"name":"side","type":"uint8","indexed":false},
{"name":"tokenId","type":"uint256","indexed":false},
{"name":"makerAmountFilled","type":"uint256","indexed":false},
{"name":"takerAmountFilled","type":"uint256","indexed":false},
{"name":"fee","type":"uint256","indexed":false},
{"name":"builder","type":"bytes32","indexed":false},
{"name":"metadata","type":"bytes32","indexed":false}]}]"#;

pub const SWAP_ABI: &str = r#"[{"type":"event","name":"Swap","anonymous":false,"inputs":[
{"name":"sender","type":"address","indexed":true},
{"name":"recipient","type":"address","indexed":true},
{"name":"amount0","type":"int256","indexed":false},
{"name":"amount1","type":"int256","indexed":false},
{"name":"sqrtPriceX96","type":"uint160","indexed":false},
{"name":"liquidity","type":"uint128","indexed":false},
{"name":"tick","type":"int24","indexed":false}]}]"#;

/// Nuthatch's registry for the same (topic0, address) set.
pub fn nuthatch_registry(entries: &[Entry]) -> DecodeRegistry {
    let specs = entries
        .iter()
        .enumerate()
        .map(|(i, e)| ContractSpec {
            alias: format!("c{i}"),
            address: alloy_primitives::Address::from(e.addr),
            abi: serde_json::from_str::<JsonAbi>(if e.kind == flat::KIND_ORDER {
                ORDER_ABI
            } else {
                SWAP_ABI
            })
            .unwrap(),
            events: vec![],
        })
        .collect();
    DecodeRegistry::build(specs).unwrap()
}

/// The same logs as the owned structs Nuthatch's decoder takes.
pub fn to_logs(text: &[u8], refs: &[LogRef]) -> Vec<Log> {
    let s = |r: (u32, u32)| {
        std::str::from_utf8(&text[r.0 as usize..(r.0 + r.1) as usize])
            .unwrap()
            .to_string()
    };
    refs.iter()
        .enumerate()
        .map(|(i, l)| {
            let line = &text[l.addr.0 as usize..(l.data.0 + l.data.1) as usize];
            let topics = std::str::from_utf8(line)
                .unwrap()
                .split('|')
                .nth(1)
                .unwrap();
            Log {
                address: s(l.addr),
                topics: if topics.is_empty() {
                    vec![]
                } else {
                    topics.split(',').map(String::from).collect()
                },
                data: s(l.data),
                block_number: i as u64,
                block_hash: format!("0x{:064x}", i),
                tx_hash: format!("0x{:064x}", i),
                log_index: 0,
                tx_index: None,
            }
        })
        .collect()
}

/// Turn a flat record back into the typed params Nuthatch produces.
pub fn record_params(r: &[u8]) -> Vec<(&'static str, Value)> {
    let a = |at: usize| Value::Address(r[at..at + 20].try_into().unwrap());
    let w32 = |at: usize| -> [u8; 32] { r[at..at + 32].try_into().unwrap() };
    let b32 = |at: usize| Value::Bytes(r[at..at + 32].to_vec());
    match r[0] {
        flat::KIND_ORDER => vec![
            ("orderHash", b32(21)),
            ("maker", a(53)),
            ("taker", a(73)),
            (
                "side",
                Value::U64(u64::from_be_bytes(r[93..101].try_into().unwrap())),
            ),
            ("tokenId", Value::Word32(w32(101))),
            ("makerAmountFilled", Value::Word32(w32(133))),
            ("takerAmountFilled", Value::Word32(w32(165))),
            ("fee", Value::Word32(w32(197))),
            ("builder", b32(229)),
            ("metadata", b32(261)),
        ],
        flat::KIND_SWAP => vec![
            ("sender", a(21)),
            ("recipient", a(41)),
            ("amount0", Value::IWord32(w32(61))),
            ("amount1", Value::IWord32(w32(93))),
            ("sqrtPriceX96", Value::Word32(w32(125))),
            ("liquidity", Value::Word16(r[157..173].try_into().unwrap())),
            (
                "tick",
                Value::I64(i64::from_be_bytes(r[173..181].try_into().unwrap())),
            ),
        ],
        _ => vec![],
    }
}

/// Compare one record to what Nuthatch did with the same log. `Ok` when identical.
pub fn matches(
    nut: &Result<Option<DecodedRow>, impl std::fmt::Debug>,
    rec: &[u8],
) -> Result<(), String> {
    match nut {
        Err(e) if rec[0] == flat::KIND_ERR => {
            let _ = e;
            Ok(())
        }
        Ok(None) if rec[0] == flat::KIND_NONE => Ok(()),
        Ok(Some(row)) if rec[0] == flat::KIND_ORDER || rec[0] == flat::KIND_SWAP => {
            let want = record_params(rec);
            if row.address != format!("0x{}", hex::encode(&rec[1..21])) {
                return Err("emitter differs".into());
            }
            if row.params.len() != want.len() {
                return Err("param count differs".into());
            }
            for ((n, v), (wn, wv)) in row.params.iter().zip(&want) {
                if n != wn || v != wv {
                    return Err(format!("{n}: nuthatch {v:?} kernel {wn} {wv:?}"));
                }
            }
            Ok(())
        }
        other => Err(format!("kind {} but nuthatch {:?}", rec[0], other)),
    }
}

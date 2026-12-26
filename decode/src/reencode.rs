//! A decoded row back to the log it came from (#3277): `topics` and `data` are not stored, so they
//! are re-encoded from the typed params in canonical ABI form.
//!
//! Canonical is what Solidity and Vyper emit. A contract that hand-writes a non-canonical log (dirty
//! high bits, trailing bytes) is re-encoded in canonical form, which is not byte-for-byte its own.

use alloy_dyn_abi::DynSolValue;
use alloy_primitives::{Address, B256, I256, U256};
use serde_json::Value as Json;

use crate::registry::EventDecoder;

impl EventDecoder {
    /// Whether every param of this event can be re-encoded exactly from its stored value. Arrays and
    /// tuples in `data` are not, and neither is `function`.
    pub fn reencodable(&self) -> bool {
        self.columns.iter().all(|c| {
            // An indexed dynamic value is stored as the topic's own hash.
            (c.indexed && c.kind == crate::registry::StorageKind::Hash32)
                || zero(&c.sol_type).is_some()
        })
    }

    /// The `(topics, data)` of a stored row of this event's table, or `None` where they cannot be
    /// rebuilt exactly.
    pub fn raw_log(&self, row: &Json) -> Option<(Vec<B256>, Vec<u8>)> {
        let mut topics = vec![self.topic0];
        let mut body = Vec::new();
        for c in &self.columns {
            let stored = row.get(&c.name)?;
            if c.indexed && c.kind == crate::registry::StorageKind::Hash32 {
                topics.push(stored.as_str()?.parse().ok()?);
                continue;
            }
            let value = parse(&c.sol_type, stored)?;
            if c.indexed {
                topics.push(B256::try_from(value.abi_encode().as_slice()).ok()?);
            } else {
                body.push(value);
            }
        }
        let data = if body.is_empty() {
            Vec::new()
        } else {
            DynSolValue::Tuple(body).abi_encode_params()
        };
        Some((topics, data))
    }
}

/// The width of `uintN`/`intN` after its prefix.
fn width(rest: &str) -> Option<usize> {
    let bits = if rest.is_empty() {
        256
    } else {
        rest.parse().ok()?
    };
    (bits > 0 && bits <= 256 && bits % 8 == 0).then_some(bits)
}

/// A value of each supported type, `None` for every other.
fn zero(ty: &str) -> Option<DynSolValue> {
    Some(match ty {
        "address" => DynSolValue::Address(Address::ZERO),
        "bool" => DynSolValue::Bool(false),
        "string" => DynSolValue::String(String::new()),
        "bytes" => DynSolValue::Bytes(Vec::new()),
        _ if ty.ends_with(']') => return None,
        _ => {
            if let Some(rest) = ty.strip_prefix("uint") {
                DynSolValue::Uint(U256::ZERO, width(rest)?)
            } else if let Some(rest) = ty.strip_prefix("int") {
                DynSolValue::Int(I256::ZERO, width(rest)?)
            } else {
                let n: usize = ty.strip_prefix("bytes")?.parse().ok()?;
                (1..=32)
                    .contains(&n)
                    .then_some(DynSolValue::FixedBytes(B256::ZERO, n))?
            }
        }
    })
}

/// A stored value (a JSON value from the hot store, or text from a sealed segment) as type `ty`.
fn parse(ty: &str, stored: &Json) -> Option<DynSolValue> {
    let text = match stored {
        Json::String(s) => s.clone(),
        Json::Number(n) => n.to_string(),
        Json::Bool(b) => b.to_string(),
        _ => return None,
    };
    let hex = || alloy_primitives::hex::decode(&text).ok();
    Some(match zero(ty)? {
        DynSolValue::Address(_) => DynSolValue::Address(text.parse().ok()?),
        DynSolValue::Bool(_) => DynSolValue::Bool(text.parse().ok()?),
        // Decoding replaced any invalid UTF-8, so the original bytes are gone.
        DynSolValue::String(_) if text.contains('\u{fffd}') => return None,
        DynSolValue::String(_) => DynSolValue::String(text.clone()),
        DynSolValue::Bytes(_) => DynSolValue::Bytes(hex()?),
        DynSolValue::Uint(_, bits) => {
            DynSolValue::Uint(U256::from_str_radix(&text, 10).ok()?, bits)
        }
        DynSolValue::Int(_, bits) => DynSolValue::Int(text.parse().ok()?, bits),
        DynSolValue::FixedBytes(_, n) => {
            let raw = hex().filter(|r| r.len() == n)?;
            let mut word = B256::ZERO;
            word[..n].copy_from_slice(&raw);
            DynSolValue::FixedBytes(word, n)
        }
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use crate::registry::{ContractSpec, DecodeRegistry};
    use crate::rpc::Log;
    use alloy_dyn_abi::DynSolValue;
    use alloy_primitives::{keccak256, Address, B256, I256, U256};

    fn registry(event: &str) -> DecodeRegistry {
        DecodeRegistry::build(vec![ContractSpec {
            alias: "c".into(),
            address: Address::repeat_byte(0x11),
            abi: alloy_json_abi::JsonAbi::parse([event]).unwrap(),
            events: Vec::new(),
        }])
        .unwrap()
    }

    #[test]
    fn a_stored_row_re_encodes_to_the_log_it_came_from() {
        let reg = registry(
            "event E(address indexed a, int24 indexed t, string indexed tag, uint256 big, \
             int128 neg, uint64 small, bool flag, bytes4 sel, string name, bytes blob)",
        );
        let dec = reg.tables()[0];
        let topics = vec![
            dec.topic0,
            B256::left_padding_from(&[0x22; 20]),
            B256::from(I256::try_from(-7).unwrap().to_be_bytes::<32>()),
            keccak256("tag"),
        ];
        let mut sel = B256::ZERO;
        sel[..4].copy_from_slice(&[1, 2, 3, 4]);
        let data = DynSolValue::Tuple(vec![
            DynSolValue::Uint(U256::MAX, 256),
            DynSolValue::Int(I256::try_from(-5).unwrap(), 128),
            DynSolValue::Uint(U256::from(9), 64),
            DynSolValue::Bool(true),
            DynSolValue::FixedBytes(sel, 4),
            DynSolValue::String("héllo".into()),
            DynSolValue::Bytes(vec![0xab; 40]),
        ])
        .abi_encode_params();
        let log = Log {
            address: format!("{:#x}", dec.contract),
            topics: topics.iter().map(|t| format!("{t:#x}")).collect(),
            data: format!("0x{}", hex::encode(&data)),
            block_number: 5,
            block_hash: "0x01".into(),
            tx_hash: "0x02".into(),
            log_index: 3,
            tx_index: None,
        };
        let row = reg.decode(&log).unwrap().unwrap().to_json();
        assert!(dec.reencodable());
        assert_eq!(dec.raw_log(&row), Some((topics, data)));
    }

    #[test]
    fn arrays_and_lossy_strings_are_not_re_encoded() {
        assert!(!registry("event E(uint256[] xs)").tables()[0].reencodable());
        assert!(!registry("event E((uint256,bool) t)").tables()[0].reencodable());
        let reg = registry("event E(string s)");
        let row = serde_json::json!({ "s": "a\u{fffd}b" });
        assert_eq!(reg.tables()[0].raw_log(&row), None);
    }
}

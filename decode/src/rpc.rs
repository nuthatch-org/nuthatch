use anyhow::{anyhow, bail, Context, Result};
#[cfg(not(target_arch = "wasm32"))]
use serde::de::value::MapAccessDeserializer;
#[cfg(not(target_arch = "wasm32"))]
use serde::de::{Deserializer, Error, MapAccess, Visitor};
#[cfg(not(target_arch = "wasm32"))]
use serde::Deserialize;
use serde_json::Value;
#[cfg(not(target_arch = "wasm32"))]
use std::fmt;
#[cfg(not(target_arch = "wasm32"))]
use std::marker::PhantomData;

/// A single log entry as returned by `eth_getLogs`.
///
/// `Serialize`/`Deserialize` are here for RFC-0039's recorded tape, which persists whatever a
/// `Source` returned so a benchmark can be replayed from disk. serde is already a dependency of this
/// crate, so this costs nothing new and does not widen the dbsp-free dependency graph #581 extracted
/// this crate to protect.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Log {
    /// Emitting contract. Unused while we filter by a single address in the query, but retained
    /// for multi-contract / ABI-priority decode in later slices.
    #[allow(dead_code)]
    pub address: String,
    pub topics: Vec<String>,
    pub data: String,
    pub block_number: u64,
    pub block_hash: String,
    pub tx_hash: String,
    pub log_index: u64,
    /// The log's `transactionIndex`, the position of its transaction in the block (#3278). `None`
    /// when the source did not say: an RPC that omits the field, a pending log, a tape recorded
    /// before this field existed. Never filled with a guess, and a real 0 is `Some(0)`. Skipped when
    /// `None` so a tape without it serialises byte-identically to one written before.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tx_index: Option<u64>,
}

impl Log {
    /// One entry of an `eth_getLogs` result. Here rather than in the node's RPC client so a tab
    /// (RFC-0065) reads logs exactly as the node does.
    pub fn from_rpc(v: &Value) -> Result<Log> {
        let topics = v
            .get("topics")
            .and_then(Value::as_array)
            .map(|t| {
                t.iter()
                    .map(|x| {
                        x.as_str()
                            .map(String::from)
                            .ok_or_else(|| anyhow!("log topic is not a string: {x}"))
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .transpose()?
            .unwrap_or_default();
        let log_index = parse_hex_u64(&field_str(v, "logIndex")?)?;
        // `DecodedRow::seq` packs log_index into 20 bits; a wider one would collide with another row.
        if log_index >= 1 << 20 {
            bail!("log index {log_index} does not fit the 20-bit _seq field");
        }
        Ok(Log {
            address: field_str(v, "address")?,
            topics,
            data: field_str(v, "data").unwrap_or_default(),
            block_number: parse_hex_u64(&field_str(v, "blockNumber")?)?,
            block_hash: field_str(v, "blockHash").unwrap_or_default(),
            tx_hash: field_str(v, "transactionHash")?,
            log_index,
            tx_index: match v.get("transactionIndex") {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) => Some(
                    parse_hex_u64(s)
                        .context("log field 'transactionIndex' is not a hex quantity")?,
                ),
                // Not the spec's shape, but unambiguous: some clients send a plain JSON number.
                Some(Value::Number(n)) => Some(
                    n.as_u64()
                        .ok_or_else(|| anyhow!("log field 'transactionIndex' is not a u64: {n}"))?,
                ),
                Some(other) => bail!("log field 'transactionIndex' is not a quantity: {other}"),
            },
        })
    }
}

#[cfg(not(target_arch = "wasm32"))]
/// A `T` read from a JSON object only: serde's derived structs also accept an array of their fields.
pub struct MapOnly<T>(pub T);

#[cfg(not(target_arch = "wasm32"))]
impl<'de, T: Deserialize<'de>> Deserialize<'de> for MapOnly<T> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        struct Object<T>(PhantomData<T>);
        impl<'de, T: Deserialize<'de>> Visitor<'de> for Object<T> {
            type Value = MapOnly<T>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("an object")
            }
            fn visit_map<A: MapAccess<'de>>(
                self,
                map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                T::deserialize(MapAccessDeserializer::new(map)).map(MapOnly)
            }
        }
        d.deserialize_map(Object(PhantomData))
    }
}

#[cfg(not(target_arch = "wasm32"))]
/// One `eth_getLogs` entry read straight from the response bytes, for the shape the spec gives.
///
/// Stricter than [`Log::from_rpc`] on purpose: whatever it refuses, the caller reads again through
/// `from_rpc`, which alone decides what is tolerated and how an error reads.
pub struct RpcLog {
    pub log: Log,
    pub removed: bool,
    pub block_timestamp: Option<u64>,
}

#[cfg(not(target_arch = "wasm32"))]
impl<'de> Deserialize<'de> for RpcLog {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Fields {
            address: String,
            topics: Vec<String>,
            data: String,
            block_number: Quantity,
            block_hash: String,
            transaction_hash: String,
            log_index: Quantity,
            transaction_index: Option<Quantity>,
            removed: Option<bool>,
            block_timestamp: Option<Quantity>,
        }
        let MapOnly(f) = MapOnly::<Fields>::deserialize(d)?;
        if f.log_index.0 >= 1 << 20 {
            return Err(D::Error::custom("log index does not fit _seq"));
        }
        Ok(RpcLog {
            log: Log {
                address: f.address,
                topics: f.topics,
                data: f.data,
                block_number: f.block_number.0,
                block_hash: f.block_hash,
                tx_hash: f.transaction_hash,
                log_index: f.log_index.0,
                tx_index: f.transaction_index.map(|q| q.0),
            },
            removed: f.removed == Some(true),
            block_timestamp: f.block_timestamp.map(|q| q.0),
        })
    }
}

#[cfg(not(target_arch = "wasm32"))]
/// A hex quantity, parsed without keeping its text.
struct Quantity(u64);

#[cfg(not(target_arch = "wasm32"))]
impl<'de> Deserialize<'de> for Quantity {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        struct Hex;
        impl Visitor<'_> for Hex {
            type Value = Quantity;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a hex quantity")
            }
            fn visit_str<E: Error>(self, s: &str) -> std::result::Result<Quantity, E> {
                parse_hex_u64(s).map(Quantity).map_err(E::custom)
            }
        }
        d.deserialize_str(Hex)
    }
}

fn field_str(v: &Value, key: &str) -> Result<String> {
    v.get(key)
        .and_then(Value::as_str)
        .map(String::from)
        .ok_or_else(|| anyhow!("log missing field '{key}'"))
}

pub fn parse_hex_u64(s: &str) -> Result<u64> {
    let s = s.strip_prefix("0x").unwrap_or(s);
    u64::from_str_radix(s, 16).with_context(|| format!("bad hex number '{s}'"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rpc_log(topics: Value, log_index: &str) -> Value {
        serde_json::json!({
            "address": "0x11",
            "topics": topics,
            "data": "0x",
            "blockNumber": "0x1",
            "blockHash": "0xbh",
            "transactionHash": "0xtx",
            "logIndex": log_index,
        })
    }

    /// #2228: a malformed topic used to vanish, shifting every later topic into the wrong parameter.
    #[test]
    fn a_non_string_topic_is_refused_not_dropped() {
        let ok = Log::from_rpc(&rpc_log(serde_json::json!(["0xaa", "0xbb"]), "0x0")).unwrap();
        assert_eq!(ok.topics, vec!["0xaa", "0xbb"]);
        let err = Log::from_rpc(&rpc_log(serde_json::json!(["0xaa", null, "0xbb"]), "0x0"))
            .expect_err("a null topic must be refused");
        assert!(format!("{err:#}").contains("topic"), "{err:#}");
    }

    /// #2228: `_seq` keeps 20 bits of log_index, so a wider one would alias another row's key.
    #[test]
    fn a_log_index_wider_than_the_seq_field_is_refused() {
        let topics = serde_json::json!([]);
        assert_eq!(
            Log::from_rpc(&rpc_log(topics.clone(), "0xfffff"))
                .unwrap()
                .log_index,
            0xF_FFFF
        );
        let err = Log::from_rpc(&rpc_log(topics, "0x100000")).expect_err("must be refused");
        assert!(format!("{err:#}").contains("20-bit"), "{err:#}");
    }

    fn with_tx_index(tx_index: Value) -> Value {
        let mut v = rpc_log(serde_json::json!([]), "0x0");
        v["transactionIndex"] = tx_index;
        v
    }

    /// #3278: the upstream's hex quantity is kept as the integer it encodes, and a real 0 is a value.
    #[test]
    fn transaction_index_is_parsed_from_the_hex_quantity() {
        let at = |s: &str| {
            Log::from_rpc(&with_tx_index(serde_json::json!(s)))
                .unwrap()
                .tx_index
        };
        assert_eq!(at("0x0"), Some(0));
        assert_eq!(at("0x1f"), Some(31));
    }

    /// #3278: a source that omits the field (or sends null, as for a pending log) still decodes, and
    /// the index is unknown rather than a made-up 0.
    #[test]
    fn a_log_without_transaction_index_decodes_with_it_unknown() {
        let missing = Log::from_rpc(&rpc_log(serde_json::json!([]), "0x0")).unwrap();
        assert_eq!(missing.tx_index, None);
        let null = Log::from_rpc(&with_tx_index(Value::Null)).unwrap();
        assert_eq!(null.tx_index, None);
    }

    /// #3278: a value that is there but unreadable is refused, not dropped to "unknown".
    #[test]
    fn a_malformed_transaction_index_is_refused() {
        assert_eq!(
            Log::from_rpc(&with_tx_index(serde_json::json!(7)))
                .unwrap()
                .tx_index,
            Some(7)
        );
        for bad in [
            serde_json::json!("0xzz"),
            serde_json::json!(-1),
            serde_json::json!(true),
        ] {
            let err = Log::from_rpc(&with_tx_index(bad)).expect_err("must be refused");
            assert!(format!("{err:#}").contains("transactionIndex"), "{err:#}");
        }
    }

    /// #3278: a tape entry written before the field existed still reads, and one without it writes
    /// the same bytes it always did.
    #[test]
    fn a_log_serialised_without_tx_index_round_trips_unchanged() {
        let old = r#"{"address":"0x11","topics":[],"data":"0x","block_number":1,"block_hash":"0xbh","tx_hash":"0xtx","log_index":0}"#;
        let log: Log = serde_json::from_str(old).unwrap();
        assert_eq!(log.tx_index, None);
        assert_eq!(serde_json::to_string(&log).unwrap(), old);
        let new = Log::from_rpc(&with_tx_index(serde_json::json!("0x1f"))).unwrap();
        let back: Log = serde_json::from_str(&serde_json::to_string(&new).unwrap()).unwrap();
        assert_eq!(back.tx_index, Some(31));
    }
}

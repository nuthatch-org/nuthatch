//! Solidity `string` carries no UTF-8 promise, and alloy decodes it lossily, so `ff` and `fe` both
//! become U+FFFD. Strings are decoded as `bytes` instead (same wire encoding) and converted here.

use alloy_dyn_abi::{DynSolType, DynSolValue};
use std::borrow::Cow;

/// Leads the stored form of a `string` that is not UTF-8: this noncharacter, `0x`, the bytes in hex.
/// Text that itself starts with it is escaped the same way, so no two inputs share an output.
pub const ESCAPE: char = '\u{FDD0}';

pub fn string_from_bytes(raw: &[u8]) -> String {
    match std::str::from_utf8(raw) {
        Ok(text) if !text.starts_with(ESCAPE) => text.to_owned(),
        _ => format!("{ESCAPE}0x{}", hex::encode(raw)),
    }
}

/// The inverse of [`string_from_bytes`].
pub fn string_bytes(text: &str) -> Cow<'_, [u8]> {
    text.strip_prefix(ESCAPE)
        .and_then(|rest| rest.strip_prefix("0x"))
        .and_then(|digits| hex::decode(digits).ok())
        .map_or(Cow::Borrowed(text.as_bytes()), Cow::Owned)
}

fn has_string(ty: &DynSolType) -> bool {
    match ty {
        DynSolType::String => true,
        DynSolType::Array(inner) | DynSolType::FixedArray(inner, _) => has_string(inner),
        DynSolType::Tuple(items) => items.iter().any(has_string),
        _ => false,
    }
}

fn as_bytes_type(ty: &DynSolType) -> DynSolType {
    match ty {
        DynSolType::String => DynSolType::Bytes,
        DynSolType::Array(inner) => DynSolType::Array(Box::new(as_bytes_type(inner))),
        DynSolType::FixedArray(inner, n) => {
            DynSolType::FixedArray(Box::new(as_bytes_type(inner)), *n)
        }
        DynSolType::Tuple(items) => DynSolType::Tuple(items.iter().map(as_bytes_type).collect()),
        other => other.clone(),
    }
}

fn restore(ty: &DynSolType, value: DynSolValue) -> DynSolValue {
    let each = |inner: &DynSolType, items: Vec<DynSolValue>| {
        items.into_iter().map(|v| restore(inner, v)).collect()
    };
    match (ty, value) {
        (DynSolType::String, DynSolValue::Bytes(raw)) => {
            DynSolValue::String(string_from_bytes(&raw))
        }
        (DynSolType::Array(inner), DynSolValue::Array(items)) => {
            DynSolValue::Array(each(inner, items))
        }
        (DynSolType::FixedArray(inner, _), DynSolValue::FixedArray(items)) => {
            DynSolValue::FixedArray(each(inner, items))
        }
        (DynSolType::Tuple(types), DynSolValue::Tuple(items)) => DynSolValue::Tuple(
            types
                .iter()
                .zip(items)
                .map(|(t, v)| restore(t, v))
                .collect(),
        ),
        (_, other) => other,
    }
}

/// `true` where [`decode_sequence`] is needed; anything else may go to alloy as it is.
pub fn holds_string(types: &[DynSolType]) -> bool {
    types.iter().any(has_string)
}

/// ABI-decode a parameter sequence, keeping every `string` lossless.
pub fn decode_sequence(
    types: &[DynSolType],
    data: &[u8],
) -> Result<Vec<DynSolValue>, alloy_dyn_abi::Error> {
    let raw = DynSolType::Tuple(types.iter().map(as_bytes_type).collect());
    let DynSolValue::Tuple(values) = raw.abi_decode_sequence(data)? else {
        unreachable!("a tuple type decodes to a tuple")
    };
    Ok(types
        .iter()
        .zip(values)
        .map(|(t, v)| restore(t, v))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_byte_string_round_trips() {
        let marked = format!("{ESCAPE}0xff");
        for raw in [
            &b""[..],
            b"plain",
            b"0xff",
            &[0xff],
            &[0xfe],
            &[b'a', 0xc3],
            marked.as_bytes(),
        ] {
            assert_eq!(string_bytes(&string_from_bytes(raw)).as_ref(), raw);
        }
    }
}

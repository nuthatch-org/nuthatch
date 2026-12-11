//! Reading a contract ABI in the shapes the rest of the toolchain writes it.

use alloy_json_abi::JsonAbi;
use serde_json::Value;

/// Parse an ABI, reading an event without `anonymous` as `anonymous: false`, the Solidity default.
/// viem and wagmi ABIs leave it out and alloy requires it (#2397). The file on disk is never
/// rewritten, so a nest's identity is the same whichever shape it was given in.
///
/// An ABI that lists `constructor` more than once keeps the first, and one that lists the same
/// event twice keeps the first of them. Compound v2's Comptroller ABI has two constructors and its
/// cToken ABI has `NewReserveFactor` twice (both from the pre-0.4.22 era). alloy refuses the first
/// with `duplicate field self.constructor`, and the second parses but gives one event two tables,
/// which `init` then refuses as "declared twice". A constructor never emits a log, and two events
/// of one signature are one event, so nothing decoded depends on which copy is kept.
pub fn parse(mut abi: Value) -> serde_json::Result<JsonAbi> {
    if let Value::Array(items) = &mut abi {
        let mut seen_constructor = false;
        let mut seen_events = std::collections::HashSet::new();
        items.retain(|item| match item.get("type").and_then(Value::as_str) {
            Some("constructor") => !std::mem::replace(&mut seen_constructor, true),
            Some("event") => seen_events.insert(event_shape(item)),
            _ => true,
        });
        for item in items {
            if item.get("type").and_then(Value::as_str) != Some("event") {
                continue;
            }
            if let Value::Object(fields) = item {
                fields.entry("anonymous").or_insert(Value::Bool(false));
            }
        }
    }
    serde_json::from_value(abi)
}

/// What makes two event entries the same event: the name and each input's type, `indexed` flag and
/// tuple shape. Parameter names and `internalType` change neither the selector nor the decoded values.
fn event_shape(item: &Value) -> String {
    fn param(p: &Value) -> String {
        let components: Vec<String> = p
            .get("components")
            .and_then(Value::as_array)
            .map(|c| c.iter().map(param).collect())
            .unwrap_or_default();
        format!(
            "{}:{}:[{}]",
            p.get("type").and_then(Value::as_str).unwrap_or(""),
            p.get("indexed").and_then(Value::as_bool).unwrap_or(false),
            components.join(",")
        )
    }
    let inputs: Vec<String> = item
        .get("inputs")
        .and_then(Value::as_array)
        .map(|i| i.iter().map(param).collect())
        .unwrap_or_default();
    format!(
        "{}({}){}",
        item.get("name").and_then(Value::as_str).unwrap_or(""),
        inputs.join(","),
        item.get("anonymous")
            .and_then(Value::as_bool)
            .unwrap_or(false)
    )
}

/// [`parse`] from the text of an ABI file.
pub fn parse_str(raw: &str) -> serde_json::Result<JsonAbi> {
    parse(serde_json::from_str(raw)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    const VIEM_EVENT: &str = r#"[{"type":"event","name":"Transfer","inputs":[
        {"name":"from","type":"address","indexed":true},
        {"name":"to","type":"address","indexed":true},
        {"name":"value","type":"uint256","indexed":false}]}]"#;

    #[test]
    fn an_event_without_anonymous_parses_as_not_anonymous() {
        let abi = parse_str(VIEM_EVENT).unwrap();
        let ev = abi.events().next().unwrap();
        assert!(!ev.anonymous);
        assert_eq!(
            format!("0x{}", hex::encode(ev.selector())),
            "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
        );
    }

    #[test]
    fn an_explicitly_anonymous_event_stays_anonymous() {
        let raw = VIEM_EVENT.replace(r#""type":"event","#, r#""type":"event","anonymous":true,"#);
        assert!(parse_str(&raw).unwrap().events().next().unwrap().anonymous);
    }

    /// Compound v2's Comptroller ABI (`graphprotocol/compound-v2-subgraph`, `abis/comptroller.json`)
    /// lists two constructors; `nuthatch init --from-subgraph` died on it with
    /// `duplicate field self.constructor`.
    #[test]
    fn an_abi_with_two_constructors_parses_and_keeps_its_events() {
        let raw = r#"[
            {"type":"constructor","inputs":[],"payable":false,"stateMutability":"nonpayable"},
            {"type":"constructor","inputs":[],"payable":false,"stateMutability":"nonpayable"},
            {"type":"event","name":"MarketEntered","anonymous":false,"inputs":[
                {"name":"cToken","type":"address","indexed":false},
                {"name":"account","type":"address","indexed":false}]}]"#;
        let abi = parse_str(raw).unwrap();
        assert!(abi.constructor.is_some());
        assert_eq!(abi.events().count(), 1);
    }

    /// Compound v2's cToken ABI lists `NewReserveFactor(uint256,uint256)` twice.
    #[test]
    fn an_event_listed_twice_is_one_event_but_overloads_stay_apart() {
        let ev = |name: &str, ty: &str| {
            format!(
                r#"{{"type":"event","name":"{name}","anonymous":false,"inputs":[
                    {{"name":"a","type":"{ty}","indexed":false}}]}}"#
            )
        };
        let raw = format!(
            "[{},{},{}]",
            ev("NewReserveFactor", "uint256"),
            ev("NewReserveFactor", "uint256"),
            ev("NewReserveFactor", "address")
        );
        assert_eq!(parse_str(&raw).unwrap().events().count(), 2);
    }

    #[test]
    fn a_non_abi_still_fails() {
        assert!(parse_str(r#"{"specVersion":"0.0.5"}"#).is_err());
    }
}

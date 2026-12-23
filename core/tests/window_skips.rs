//! #3426: `decode_window` skips logs nothing can decode, and never one something can.

use nuthatch_core::factory::{ChildRegistry, Declared, FactoryDecl, FactorySet, TemplateDecl};
use nuthatch_core::window::decode_window;
use nuthatch_decode::registry::{ContractSpec, DecodeRegistry, TemplateSpec};
use nuthatch_decode::rpc::Log;

const TRANSFER: &str = r#"[{"type":"event","name":"Transfer","anonymous":false,"inputs":[{"name":"from","type":"address","indexed":true},{"name":"to","type":"address","indexed":true},{"name":"value","type":"uint256","indexed":false}]}]"#;
const CREATED: &str = r#"[{"type":"event","name":"Created","anonymous":false,"inputs":[{"name":"child","type":"address","indexed":false}]}]"#;
const FACTORY: &str = "0x00000000000000000000000000000000000000ff";
const CHILD: &str = "0x00000000000000000000000000000000000000cc";
const TOPIC: &str = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef";

fn nest() -> (DecodeRegistry, FactorySet) {
    let abi = |s| nuthatch_decode::abi::parse_str(s).unwrap();
    let registry = DecodeRegistry::build_with_templates(
        vec![ContractSpec {
            alias: "f".into(),
            address: FACTORY.parse().unwrap(),
            abi: abi(CREATED),
            events: vec![],
        }],
        vec![TemplateSpec {
            name: "pair".into(),
            abi: abi(TRANSFER),
            events: vec![],
        }],
    )
    .unwrap();
    let factory = FactorySet::build(Declared {
        contracts: vec!["f".into()],
        templates: vec![TemplateDecl {
            name: "pair".into(),
            topic0_only: false,
        }],
        factories: vec![FactoryDecl {
            watch: "f".into(),
            event: "Created".into(),
            child_param: "child".into(),
            template: "pair".into(),
            start: None,
        }],
    })
    .unwrap();
    (registry, factory)
}

fn log(log_index: u64, address: &str, topics: &[&str], data: String) -> Log {
    Log {
        address: address.into(),
        topics: topics.iter().map(|t| t.to_string()).collect(),
        data,
        block_number: 7,
        block_hash: "0x0".into(),
        tx_hash: "0x0".into(),
        log_index,
        tx_index: None,
    }
}

// The child's log precedes its announcement, so only the block's second pass can keep it.
#[test]
fn a_child_log_among_unclaimed_ones_is_still_decoded() {
    let (registry, factory) = nest();
    let word = format!("0x{:064x}", 1);
    let created = format!("0x{}", hex::encode(registry.topic0s()[0]));
    let other = format!("0x{:064x}", 9);
    let child = CHILD.to_uppercase().replace("0X", "0x");
    let announced = format!("0x{:0>64}", &CHILD[2..]);
    let logs = [
        log(0, CHILD, &[&other], "0x".into()),
        log(1, &child, &[TOPIC, &word, &word], word.clone()),
        log(2, CHILD, &[], "0x".into()),
        log(3, FACTORY, &[&created], announced),
    ];
    assert!(!registry.claims_child(&logs[0]));
    assert!(registry.claims_child(&logs[1]));
    assert!(!registry.claims_child(&logs[2]));

    let (rows, found, undecoded) = decode_window(
        &registry,
        Some(&factory),
        &ChildRegistry::new(),
        &logs,
        &Default::default(),
    );
    let tables: Vec<_> = rows.iter().map(|r| r.table.as_str()).collect();
    assert_eq!(tables, ["pair__transfer", "f__created"]);
    assert_eq!(found.len(), 1);
    assert!(undecoded.is_empty());
}

//! The query `nuthatch dev --detach` prints once the nest holds a row.
//!
//! Tables are named from the ABI, and most of a contract's events are quiet in any short window, so a
//! query guessed from the schema mostly answers `(0 rows)`. The running nest knows which table has
//! rows, so this asks it: the printed command returns some when pasted.

use serde_json::Value;

/// Event columns shown beside `block_number`: few enough that a row fits a terminal line.
const COLUMNS: usize = 3;

/// `sql` for the nest at `dir`, as the operator should type it. `None` when the hot store holds no row
/// (every one sealed away) or its table is not one `/tables` describes: no hint beats a wrong one.
pub(crate) async fn command(client: &reqwest::Client, url: &str, dir: &str) -> Option<String> {
    let get = |path: &'static str| async move {
        let resp = client.get(format!("{url}{path}")).send().await.ok()?;
        resp.json::<Value>().await.ok()
    };
    let recent = get("/entities").await?;
    let table = busiest_table(&recent)?;
    let sql = query(&get("/tables").await?, table)?;
    Some(typed(crate::launcher::program(), dir, url, &sql))
}

/// The table most of the recent rows are in; on a tie, the one with the newest row.
fn busiest_table(recent: &Value) -> Option<&str> {
    let items = recent["items"].as_array()?;
    let tables: Vec<&str> = items.iter().filter_map(|r| r["table"].as_str()).collect();
    let rows = |t: &str| tables.iter().filter(|other| **other == t).count();
    // Newest first, and `max_by_key` keeps the last of equals.
    tables.iter().rev().copied().max_by_key(|t| rows(t))
}

/// Five rows of `table`: the block, then the event's first fields that print short. Hashes, blobs and
/// arrays are left out unless the event has nothing else; an event with no field shows every column.
fn query(tables: &Value, table: &str) -> Option<String> {
    let listed = tables["tables"].as_array()?;
    let columns = listed.iter().find(|t| t["table"] == table)?["columns"].as_array()?;
    let fields: Vec<(&str, bool)> = columns
        .iter()
        .filter(|c| c["sol_type"] != "implicit")
        .filter_map(|c| {
            let long = ["fixed_bytes", "bytes", "hash32", "json"];
            let short = !long.iter().any(|kind| c["storage"] == *kind);
            Some((c["name"].as_str()?, short))
        })
        .collect();
    let any_short = fields.iter().any(|(_, short)| *short);
    let shown: String = fields
        .iter()
        .filter(|(_, short)| *short || !any_short)
        .take(COLUMNS)
        // Always quoted: `from` and `to` are reserved words, and it is never wrong.
        .map(|(name, _)| format!(", \"{}\"", name.replace('"', "\"\"")))
        .collect();
    let columns = match shown.as_str() {
        "" => "*".to_string(),
        shown => format!("block_number{shown}"),
    };
    Some(format!("SELECT {columns} FROM {table} LIMIT 5"))
}

fn typed(program: &str, dir: &str, url: &str, sql: &str) -> String {
    use crate::mcp::sh_quote;
    let dir = match dir {
        "." => String::new(),
        dir => format!(" --dir {}", sh_quote(dir)),
    };
    let url = match url {
        "http://127.0.0.1:8288" => String::new(),
        url => format!(" --url {}", sh_quote(url)),
    };
    format!("{program} sql{dir}{url} {}", sh_quote(sql))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn the_table_with_most_recent_rows_is_queried_not_the_first_by_name() {
        let busiest = |tables: &[&str]| {
            let items: Vec<Value> = tables.iter().map(|t| json!({ "table": t })).collect();
            busiest_table(&json!({ "items": items })).map(str::to_string)
        };
        let recent = ["w__approval", "w__transfer", "w__transfer"];
        assert_eq!(busiest(&recent).as_deref(), Some("w__transfer"));
        assert_eq!(busiest(&["b__x", "a__y"]).as_deref(), Some("b__x"));
        assert_eq!(busiest(&[]), None);
    }

    #[test]
    fn the_event_s_short_fields_are_shown_and_quoted() {
        let sql = |fields: &[(&str, &str)]| {
            let mut columns = vec![json!({"name": "block_number", "sol_type": "implicit"})];
            for (name, storage) in fields {
                columns.push(json!({"name": name, "sol_type": "t", "storage": storage}));
            }
            let tables = json!({"tables": [{"table": "m__e", "columns": columns}]});
            assert_eq!(query(&tables, "m__unlisted"), None);
            query(&tables, "m__e").unwrap()
        };
        let fields = [
            ("orderHash", "fixed_bytes"),
            ("from", "address"),
            ("ids", "json"),
            ("side", "u64"),
            ("tokenId", "word32"),
            ("fee", "word32"),
        ];
        let short = r#"SELECT block_number, "from", "side", "tokenId" FROM m__e LIMIT 5"#;
        assert_eq!(sql(&fields), short);
        let only_a_hash = r#"SELECT block_number, "orderHash" FROM m__e LIMIT 5"#;
        assert_eq!(sql(&fields[..1]), only_a_hash);
        assert_eq!(sql(&[]), "SELECT * FROM m__e LIMIT 5");
    }

    #[test]
    fn only_what_differs_from_the_default_is_typed() {
        let here = typed("nuthatch", ".", "http://127.0.0.1:8288", "SELECT 1");
        assert_eq!(here, "nuthatch sql 'SELECT 1'");
        let there = typed("nuthatch", "my nest", "http://127.0.0.1:9000", "SELECT 1");
        let flags = "--dir 'my nest' --url http://127.0.0.1:9000";
        assert_eq!(there, format!("nuthatch sql {flags} 'SELECT 1'"));
    }
}

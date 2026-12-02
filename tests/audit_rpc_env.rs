//! #3221 - `dev` takes the audit endpoint from `NUTHATCH_AUDIT_RPC`, so a keyed URL stays out of argv.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::process::Command;
use std::time::{Duration, Instant};

#[test]
fn help_names_the_variable_and_never_its_value() {
    let o = Command::new(env!("CARGO_BIN_EXE_nuthatch"))
        .args(["dev", "--help"])
        .env("NUTHATCH_AUDIT_RPC", "https://rpc.invalid/dummy-key")
        .output()
        .unwrap();
    let help = String::from_utf8_lossy(&o.stdout);
    assert!(help.contains("NUTHATCH_AUDIT_RPC"), "{help}");
    assert!(!help.contains("dummy-key"), "{help}");
}

/// Answers every request with chain id 1, enough for `dev` to get as far as starting the audit.
fn mainnet_chain_id() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for mut s in listener.incoming().flatten() {
            let mut buf = [0u8; 4096];
            let n = s.read(&mut buf).unwrap_or(0);
            let req = String::from_utf8_lossy(&buf[..n]);
            let id: String = req
                .split("\"id\":")
                .nth(1)
                .unwrap_or("1")
                .chars()
                .take_while(char::is_ascii_digit)
                .collect();
            let body = format!(r#"{{"jsonrpc":"2.0","id":{id},"result":"0x1"}}"#);
            let _ = write!(
                s,
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\nconnection: close\r\ncontent-length: {}\r\n\r\n{body}",
                body.len()
            );
        }
    });
    url
}

/// The variable alone turns the audit on: naming the indexing endpoint in it is refused.
#[test]
fn dev_takes_the_audit_endpoint_from_the_environment() {
    let url = mainnet_chain_id();
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("nuthatch.toml"),
        format!(
            "[nest]\nname = \"t\"\nchain = \"mainnet\"\nchain_id = 1\nrpc_urls = [\"{url}\"]\n"
        ),
    )
    .unwrap();
    let log = dir.path().join("dev.log");
    let out = std::fs::File::create(&log).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_nuthatch"))
        .args(["dev", "--listen", "127.0.0.1:0", "--dir"])
        .arg(dir.path())
        .env("NUTHATCH_AUDIT_RPC", &url)
        .stdout(out.try_clone().unwrap())
        .stderr(out)
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break Some(status);
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            break None;
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    let text = std::fs::read_to_string(&log).unwrap();
    assert!(
        status.is_some_and(|s| !s.success()),
        "dev kept running, so it did not read NUTHATCH_AUDIT_RPC:\n{text}"
    );
    assert!(text.to_lowercase().contains("audit"), "{text}");
}

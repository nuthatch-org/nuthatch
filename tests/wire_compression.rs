//! `eth_getLogs` over plain, gzip and deflate bodies from a loopback endpoint (#3352).
//!
//! The same batch is served in all three encodings. Wire bytes are counted by the server; peak RSS
//! is read from a child process that holds only the client. `--nocapture` prints both.
//!
//! The client negotiates no encoding today, so every mode arrives plain. The change that enables
//! it flips [`CLIENT_COMPRESSES`], after which the same tests require 3x fewer wire bytes, the
//! decoded-size cap on decoded bytes, and a same-endpoint retry when an encoding is corrupt.
//!
//! Its own target (`Cargo.toml`): the child is this binary run again.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};

use flate2::{write::GzEncoder, write::ZlibEncoder, Compression};
use nuthatch::rpc::{body_capped, RpcClient, GETLOGS_BODY_CAP};
use serde_json::{json, Value};

/// Whether the client is expected to send `Accept-Encoding: gzip, deflate`.
const CLIENT_COMPRESSES: bool = false;

const ADDRESS: &str = "0x00000000000000000000000000000000000c0de5";
const TOPIC0: &str = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef";
/// Past this a window of this size would not fit the 512 MB CI gate.
const RSS_CEILING_KB: u64 = 512 * 1024;
const RUNS: usize = 3;

#[derive(Clone, Copy, PartialEq, Debug)]
enum Encoding {
    Plain,
    Gzip,
    Deflate,
}

const ENCODINGS: [Encoding; 3] = [Encoding::Plain, Encoding::Gzip, Encoding::Deflate];

impl Encoding {
    fn name(self) -> &'static str {
        match self {
            Encoding::Plain => "identity",
            Encoding::Gzip => "gzip",
            Encoding::Deflate => "deflate",
        }
    }

    fn encode(self, body: &[u8]) -> Vec<u8> {
        match self {
            Encoding::Plain => body.to_vec(),
            Encoding::Gzip => {
                let mut e = GzEncoder::new(Vec::new(), Compression::default());
                e.write_all(body).unwrap();
                e.finish().unwrap()
            }
            // HTTP `deflate` is the zlib wrapping, not a raw deflate stream (RFC 9110 §8.4.1.2).
            Encoding::Deflate => {
                let mut e = ZlibEncoder::new(Vec::new(), Compression::default());
                e.write_all(body).unwrap();
                e.finish().unwrap()
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Behaviour {
    /// Encodes when the client says it accepts the encoding, plain otherwise.
    Negotiates(Encoding),
    /// Always labels the body and cuts the stream in half, asked or not.
    Truncates(Encoding),
    /// Always labels the body, then sends it plain.
    Mislabels(Encoding),
    /// Truncates only for a client that asked; a retry without `Accept-Encoding` gets good bytes.
    TruncatesIfAsked(Encoding),
}

#[derive(Clone, Debug)]
struct Seen {
    accept_encoding: String,
    /// Response body bytes written, after any encoding and before chunk framing.
    wire: usize,
}

/// A raw HTTP/1.1 endpoint answering every request with `body`.
fn serve(
    body: Arc<Vec<u8>>,
    behaviour: Behaviour,
    chunked: bool,
) -> (String, Arc<Mutex<Vec<Seen>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { break };
            let (body, log) = (body.clone(), log.clone());
            std::thread::spawn(move || {
                let mut out = stream.try_clone().unwrap();
                let mut input = BufReader::new(stream);
                loop {
                    let (mut length, mut accept) = (0usize, String::new());
                    loop {
                        let mut line = String::new();
                        if input.read_line(&mut line).unwrap_or(0) == 0 {
                            return;
                        }
                        let line = line.trim_end().to_ascii_lowercase();
                        if line.is_empty() {
                            break;
                        }
                        if let Some(v) = line.strip_prefix("content-length:") {
                            length = v.trim().parse().unwrap();
                        }
                        if let Some(v) = line.strip_prefix("accept-encoding:") {
                            accept = v.trim().to_string();
                        }
                    }
                    if input.read_exact(&mut vec![0; length]).is_err() {
                        return;
                    }
                    let (label, payload) = match behaviour {
                        Behaviour::Negotiates(e) if accept.contains(e.name()) => {
                            (e, e.encode(&body))
                        }
                        Behaviour::Negotiates(_) => (Encoding::Plain, body.to_vec()),
                        Behaviour::Truncates(e) => (e, halved(e.encode(&body))),
                        Behaviour::Mislabels(e) => (e, body.to_vec()),
                        Behaviour::TruncatesIfAsked(e) if accept.contains(e.name()) => {
                            (e, halved(e.encode(&body)))
                        }
                        Behaviour::TruncatesIfAsked(_) => (Encoding::Plain, body.to_vec()),
                    };
                    log.lock().unwrap().push(Seen {
                        accept_encoding: accept,
                        wire: payload.len(),
                    });
                    let mut head =
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n".to_string();
                    if label != Encoding::Plain {
                        head += &format!("Content-Encoding: {}\r\n", label.name());
                    }
                    head += &if chunked {
                        "Transfer-Encoding: chunked\r\n\r\n".to_string()
                    } else {
                        format!("Content-Length: {}\r\n\r\n", payload.len())
                    };
                    // A client that refuses the body hangs up part way; that is not our failure.
                    let sent = out.write_all(head.as_bytes()).and_then(|()| {
                        if !chunked {
                            return out.write_all(&payload);
                        }
                        for piece in payload.chunks(64 * 1024) {
                            write!(out, "{:x}\r\n", piece.len())?;
                            out.write_all(piece)?;
                            out.write_all(b"\r\n")?;
                        }
                        out.write_all(b"0\r\n\r\n")
                    });
                    if sent.is_err() {
                        return;
                    }
                }
            });
        }
    });
    (url, seen)
}

fn halved(mut bytes: Vec<u8>) -> Vec<u8> {
    bytes.truncate(bytes.len() / 2);
    bytes
}

/// SplitMix64, so hashes and addresses are as incompressible as real ones and every run agrees.
fn hex(state: &mut u64, bytes: usize) -> String {
    let mut out = String::with_capacity(bytes * 2 + 16);
    while out.len() < bytes * 2 {
        *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = *state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        out += &format!("{:016x}", z ^ (z >> 31));
    }
    out.truncate(bytes * 2);
    out
}

/// One row, as both the generator and the client's decoded log are compared.
fn row(block: u64, index: u64, tx: &str, topics: &[String], data: &str) -> String {
    format!("{block}/{index}/{tx}/{}/{data}\n", topics.join(","))
}

/// A JSON-RPC response holding `n` ERC-20 transfers, and the rows it should decode to.
fn batch(n: u64) -> (Arc<Vec<u8>>, String) {
    let mut state = 3352;
    let holders: Vec<String> = (0..500)
        .map(|_| format!("0x{:0>64}", hex(&mut state, 20)))
        .collect();
    let mut rows = String::new();
    let logs: Vec<Value> = (0..n)
        .map(|i| {
            let (block, index) = (1 + i / 100, i % 100);
            let tx = format!("0x{}", hex(&mut state, 32));
            let topics = vec![
                TOPIC0.to_string(),
                holders[(i % 499) as usize].clone(),
                holders[(i * 7 % 497) as usize].clone(),
            ];
            let data = format!("0x{:0>64}", hex(&mut state, 8));
            rows += &row(block, index, &tx, &topics, &data);
            json!({
                "address": ADDRESS, "topics": topics, "data": data,
                "blockNumber": format!("0x{block:x}"),
                "blockHash": format!("0x{block:064x}"),
                "transactionHash": tx, "transactionIndex": format!("0x{index:x}"),
                "logIndex": format!("0x{index:x}"), "removed": false,
            })
        })
        .collect();
    let body = json!({"jsonrpc": "2.0", "id": 1, "result": logs});
    (Arc::new(serde_json::to_vec(&body).unwrap()), rows)
}

fn status_kb(field: &str) -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find_map(|l| l.strip_prefix(field))
                .and_then(|v| v.trim().trim_end_matches(" kB").parse().ok())
        })
        .unwrap_or(0)
}

/// The child's half: fetch the window from the URLs it was given and report. Does nothing when the
/// suite runs it directly.
#[test]
fn client_process() {
    let Ok(urls) = std::env::var("WIRE_CHILD_URLS") else {
        return;
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let client: RpcClient =
            RpcClient::new(urls.split(',').map(String::from).collect()).unwrap();
        let before = status_kb("VmRSS:");
        let answer = client
            .get_logs(&[ADDRESS.to_string()], &[TOPIC0.to_string()], 1, 1_000)
            .await;
        let peak = status_kb("VmHWM:");
        let report = match answer {
            Ok(logs) => {
                let rows: String = logs
                    .iter()
                    .map(|l| row(l.block_number, l.log_index, &l.tx_hash, &l.topics, &l.data))
                    .collect();
                std::fs::write(std::env::var("WIRE_CHILD_ROWS").unwrap(), rows).unwrap();
                "ok".to_string()
            }
            Err(e) if body_capped(&e) => "capped".to_string(),
            Err(e) => format!("error: {e:#}").replace('\n', " "),
        };
        println!("\nWIRE|{before}|{peak}|{report}");
    });
}

struct Fetched {
    before_kb: u64,
    peak_kb: u64,
    outcome: String,
    rows: String,
}

fn fetch(urls: &[&str]) -> Fetched {
    let dir = tempfile::tempdir().unwrap();
    let rows = dir.path().join("rows");
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["client_process", "--exact", "--nocapture"])
        .env("WIRE_CHILD_URLS", urls.join(","))
        .env("WIRE_CHILD_ROWS", &rows)
        .env("NO_PROXY", "127.0.0.1")
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&out.stdout);
    let line = text
        .lines()
        .find_map(|l| l.split_once("WIRE|").map(|(_, rest)| rest))
        .unwrap_or_else(|| panic!("no report from the client: {text}"));
    let mut parts = line.splitn(3, '|');
    Fetched {
        before_kb: parts.next().unwrap().parse().unwrap(),
        peak_kb: parts.next().unwrap().parse().unwrap(),
        outcome: parts.next().unwrap().to_string(),
        rows: std::fs::read_to_string(rows).unwrap_or_default(),
    }
}

/// Rows equal to the generator's also means none twice; compared without printing megabytes.
fn assert_rows(got: &Fetched, expected: &str, case: &str) {
    assert_eq!(got.outcome, "ok", "{case}");
    assert_eq!(
        got.rows.lines().count(),
        expected.lines().count(),
        "{case}: row count"
    );
    assert!(got.rows == expected, "{case}: rows differ");
}

#[test]
fn a_batch_decodes_to_the_same_rows_in_every_encoding() {
    let (body, expected) = batch(20_000);
    assert!(body.len() < GETLOGS_BODY_CAP);
    for encoding in ENCODINGS {
        let (url, seen) = serve(body.clone(), Behaviour::Negotiates(encoding), false);
        let mut peaks = Vec::new();
        for _ in 0..RUNS {
            let got = fetch(&[&url]);
            assert_rows(&got, &expected, encoding.name());
            assert!(got.peak_kb < RSS_CEILING_KB, "peak {} kB", got.peak_kb);
            peaks.push((got.peak_kb, got.before_kb));
        }
        peaks.sort_unstable();
        let (peak, before) = peaks[RUNS / 2];
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), RUNS);
        let (wire, accept) = (seen[0].wire, seen[0].accept_encoding.clone());
        println!(
            "batch {}: decoded={} wire={wire} ratio={:.2} rss_before_kb={before} peak_rss_kb={peak} accept-encoding={accept:?}",
            encoding.name(),
            body.len(),
            body.len() as f64 / wire as f64,
        );
        assert_eq!(accept.contains("gzip"), CLIENT_COMPRESSES, "{accept:?}");
        assert_eq!(accept.contains("deflate"), CLIENT_COMPRESSES, "{accept:?}");
        if CLIENT_COMPRESSES && encoding != Encoding::Plain {
            assert!(wire * 3 <= body.len(), "{wire} of {}", body.len());
        } else {
            assert_eq!(wire, body.len());
        }
    }
}

#[test]
fn a_body_over_the_decoded_cap_is_refused() {
    let (body, _) = batch(70_000);
    assert!(body.len() > GETLOGS_BODY_CAP, "{}", body.len());
    for encoding in ENCODINGS {
        // Chunked declares no length, so only the running count of decoded bytes can refuse it.
        for chunked in [false, true] {
            let (url, seen) = serve(body.clone(), Behaviour::Negotiates(encoding), chunked);
            let got = fetch(&[&url]);
            let seen = seen.lock().unwrap();
            println!(
                "cap {} chunked={chunked}: decoded={} wire={} peak_rss_kb={} outcome={}",
                encoding.name(),
                body.len(),
                seen[0].wire,
                got.peak_kb,
                got.outcome
            );
            assert_eq!(got.outcome, "capped", "{encoding:?} chunked={chunked}");
            assert_eq!(seen.len(), 1, "a refused body is not asked for again");
            assert!(got.peak_kb < RSS_CEILING_KB, "peak {} kB", got.peak_kb);
        }
    }
}

#[test]
fn a_corrupt_encoding_moves_on_and_keeps_each_row_once() {
    let (body, expected) = batch(2_000);
    for encoding in [Encoding::Gzip, Encoding::Deflate] {
        for behaviour in [
            Behaviour::Truncates(encoding),
            Behaviour::Mislabels(encoding),
        ] {
            let (bad, bad_seen) = serve(body.clone(), behaviour, false);
            let (good, good_seen) =
                serve(body.clone(), Behaviour::Negotiates(Encoding::Plain), false);
            let got = fetch(&[&bad, &good]);
            let (bad, good) = (
                bad_seen.lock().unwrap().len(),
                good_seen.lock().unwrap().len(),
            );
            println!("corrupt {behaviour:?}: bad_requests={bad} good_requests={good}");
            assert_rows(&got, &expected, &format!("{behaviour:?}"));
            assert_eq!(bad, 1, "{behaviour:?}");
            if CLIENT_COMPRESSES {
                // It may ask the bad endpoint once more, without compression, before moving on.
                assert!(
                    (1..=2).contains(&bad) && good <= 1,
                    "{behaviour:?}: {bad}/{good}"
                );
            } else {
                // A client that never decodes reads a mislabelled plain body as it is.
                let truncated = matches!(behaviour, Behaviour::Truncates(_));
                assert_eq!((bad, good), (1, usize::from(truncated)), "{behaviour:?}");
            }
        }
    }
}

/// One endpoint and nowhere to fail over to: the window completes only if the client asks again
/// without compression, or never asked for it.
#[test]
fn a_lone_endpoint_with_a_broken_encoder_still_completes_the_window() {
    let (body, expected) = batch(2_000);
    for encoding in [Encoding::Gzip, Encoding::Deflate] {
        let (url, seen) = serve(body.clone(), Behaviour::TruncatesIfAsked(encoding), false);
        let got = fetch(&[&url]);
        let requests = seen.lock().unwrap().len();
        println!("lone {}: requests={requests}", encoding.name());
        assert_rows(&got, &expected, encoding.name());
        assert_eq!(requests, if CLIENT_COMPRESSES { 2 } else { 1 });
    }
}

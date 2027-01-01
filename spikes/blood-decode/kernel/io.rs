// Corpus and registry parsing shared by the Rust harness and the Rattle program.

use crate::flat::{Entry, LogRef};

fn hexval(c: u8) -> u8 {
    match c {
        b'0'..=b'9' => c - b'0',
        b'a'..=b'f' => c - b'a' + 10,
        _ => c - b'A' + 10,
    }
}

fn unhex_into(s: &[u8], out: &mut [u8]) {
    for i in 0..out.len() {
        out[i] = (hexval(s[2 * i]) << 4) | hexval(s[2 * i + 1]);
    }
}

/// Registry file: `kind 0xtopic0 0xaddress` per line, fixed width.
pub fn parse_registry(s: &str) -> Vec<Entry> {
    s.as_bytes()
        .split(|&c| c == b'\n')
        .filter(|l| l.len() >= 111)
        .map(|l| {
            let mut e = Entry {
                topic0: [0; 32],
                addr: [0; 20],
                kind: l[0] - b'0',
            };
            unhex_into(&l[4..68], &mut e.topic0);
            unhex_into(&l[71..111], &mut e.addr);
            e
        })
        .collect()
}

/// Index a corpus of `address|t0,t1,..|data` lines without copying any hex.
pub fn index_corpus(text: &[u8]) -> Vec<LogRef> {
    let mut out = Vec::new();
    let mut start = 0usize;
    while start < text.len() {
        let mut end = start;
        while end < text.len() && text[end] != b'\n' {
            end += 1;
        }
        let line = &text[start..end];
        let mut a = 0;
        while line[a] != b'|' {
            a += 1;
        }
        let mut b = a + 1;
        while line[b] != b'|' {
            b += 1;
        }
        let mut l = LogRef {
            addr: (start as u32, a as u32),
            topics: [(0, 0); 4],
            ntopics: 0,
            data: ((start + b + 1) as u32, (line.len() - b - 1) as u32),
        };
        if b > a + 1 {
            let mut at = a + 1;
            loop {
                let mut stop = at;
                while stop < b && line[stop] != b',' {
                    stop += 1;
                }
                if (l.ntopics as usize) < 4 {
                    l.topics[l.ntopics as usize] = ((start + at) as u32, (stop - at) as u32);
                }
                l.ntopics += 1;
                if stop >= b {
                    break;
                }
                at = stop + 1;
            }
        }
        out.push(l);
        start = end + 1;
    }
    out
}

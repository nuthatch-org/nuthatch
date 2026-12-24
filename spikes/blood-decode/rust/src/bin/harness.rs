//! harness diff|bench|edges. See ../../scripts/run.sh.

use blood_decode_spike::*;
use std::time::Instant;

/// Heap allocations inside the timed loop, in a build of its own so timings never pay for it.
#[cfg(feature = "count-allocs")]
mod count {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::sync::atomic::{AtomicU64, Ordering};
    pub static ALLOCS: AtomicU64 = AtomicU64::new(0);
    struct Counting;
    // SAFETY: every call is passed to `System` unchanged; only a counter is added.
    unsafe impl GlobalAlloc for Counting {
        unsafe fn alloc(&self, l: Layout) -> *mut u8 {
            ALLOCS.fetch_add(1, Ordering::Relaxed);
            System.alloc(l)
        }
        unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
            System.dealloc(p, l)
        }
    }
    #[global_allocator]
    static A: Counting = Counting;
}

fn allocs() -> u64 {
    #[cfg(feature = "count-allocs")]
    return count::ALLOCS.load(std::sync::atomic::Ordering::Relaxed);
    #[cfg(not(feature = "count-allocs"))]
    0
}

fn main() {
    let a: Vec<String> = std::env::args().collect();
    match a[1].as_str() {
        "edges" => edges(&a[2], &a[3]),
        "diff" => diff(&a[2], &a[3], &a[4..]),
        "bench" => bench(&a[2], &a[3], &a[4], a[5].parse().unwrap()),
        other => panic!("unknown command {other}"),
    }
}

fn load(corpus: &str, registry: &str) -> (Vec<u8>, Vec<flat::Entry>) {
    (
        std::fs::read(corpus).unwrap(),
        parse_registry(&std::fs::read_to_string(registry).unwrap()),
    )
}

fn diff(corpus: &str, registry: &str, dumps: &[String]) {
    let (text, reg) = load(corpus, registry);
    let refs = index_corpus(&text);
    let logs = to_logs(&text, &refs);
    let nut = nuthatch_registry(&reg);
    let mut out = vec![0u8; refs.len() * flat::REC];
    flat::decode_batch(&text, &reg, &refs, &mut out);
    let (mut kinds, mut bad) = ([0usize; 256], 0usize);
    for (i, (log, rec)) in logs.iter().zip(out.chunks(flat::REC)).enumerate() {
        kinds[rec[0] as usize] += 1;
        if let Err(e) = matches(&nut.decode(log), rec) {
            bad += 1;
            if bad <= 5 {
                println!("MISMATCH line {}: {e}", i + 1);
            }
        }
    }
    println!(
        "nuthatch vs rust-flat: {} logs, OrderFilled={} Swap={} none={} rejected={} mismatches={bad}",
        refs.len(), kinds[1], kinds[2], kinds[0], kinds[255]
    );
    let mut failed = bad != 0;
    for d in dumps {
        let other = std::fs::read(d).unwrap();
        let same = other == out;
        let first = other.iter().zip(&out).position(|(x, y)| x != y);
        println!(
            "{d}: {} bytes, {}",
            other.len(),
            if same {
                "byte-identical to rust-flat".to_string()
            } else {
                format!(
                    "DIFFERS (first at record {:?})",
                    first.map(|p| p / flat::REC)
                )
            }
        );
        failed |= !same;
    }
    println!(
        "{}",
        if failed {
            "DIFFERENTIAL FAILED"
        } else {
            "DIFFERENTIAL PASSED (100% match)"
        }
    );
    std::process::exit(failed as i32);
}

fn bench(which: &str, corpus: &str, registry: &str, passes: usize) {
    let (text, reg) = load(corpus, registry);
    let refs = index_corpus(&text);
    let n = refs.len();
    let a0;
    let (ns, accepted) = match which {
        "nuthatch" => {
            let logs = to_logs(&text, &refs);
            let nut = nuthatch_registry(&reg);
            a0 = allocs();
            let t = Instant::now();
            let mut acc = 0usize;
            for _ in 0..passes {
                // Rows are produced and dropped one at a time, as a decode loop holding no batch.
                for log in &logs {
                    if let Ok(Some(row)) = nut.decode(log) {
                        std::hint::black_box(&row);
                        acc += 1;
                    }
                }
            }
            (t.elapsed().as_nanos(), acc)
        }
        "flat" => {
            let mut out = vec![0u8; n * flat::REC];
            a0 = allocs();
            let t = Instant::now();
            let mut acc = 0usize;
            for _ in 0..passes {
                acc += flat::decode_batch(std::hint::black_box(&text), &reg, &refs, &mut out);
                std::hint::black_box(&out);
            }
            (t.elapsed().as_nanos(), acc)
        }
        #[cfg(feature = "blood-decode")]
        "ffi" => {
            let mut out = vec![0u8; n * flat::REC];
            let batch = ffi::Batch::new(&reg, &refs);
            a0 = allocs();
            let t = Instant::now();
            let mut acc = 0usize;
            for _ in 0..passes {
                acc += batch.decode(std::hint::black_box(&text), &mut out).unwrap();
                std::hint::black_box(&out);
            }
            (t.elapsed().as_nanos(), acc)
        }
        other => panic!("unknown decoder {other} (ffi needs --features blood-decode)"),
    };
    let heap = allocs() - a0;
    let heap = if cfg!(feature = "count-allocs") {
        format!(" heap_allocs={heap}")
    } else {
        String::new()
    };
    println!(
        "passes={passes} logs={} accepted={accepted} ns={ns}{heap}",
        n * passes
    );
}

/// Hand-built edge cases, written as a corpus plus its registry.
fn edges(out_corpus: &str, registry: &str) {
    let reg = parse_registry(&std::fs::read_to_string(registry).unwrap());
    let order = reg.iter().find(|e| e.kind == flat::KIND_ORDER).unwrap();
    let swap = reg.iter().find(|e| e.kind == flat::KIND_SWAP).unwrap();
    let h = |b: &[u8]| format!("0x{}", hex::encode(b));
    let zero = "00".repeat(32);
    let max = "ff".repeat(32);
    let min_i = format!("80{}", "00".repeat(31));
    let neg1 = max.clone();
    let max_i = format!("7f{}", "ff".repeat(31));
    let tick_neg = format!("{}fffffd", "ff".repeat(29));
    let tick_dirty = format!("01{}", "00".repeat(31));
    let z0 = format!("0x{zero}");
    let mx = format!("0x{max}");
    let ot0 = h(&order.topic0);
    let st0 = h(&swap.topic0);
    let oa = h(&order.addr);
    let sa = h(&swap.addr);
    let ot = |x: &str| format!("{ot0},{x},{x},{x}");
    let st = |x: &str| format!("{st0},{x},{x}");
    let odata = |w: &str| format!("0x{}", w.repeat(7));
    let sdata = |v: [&str; 5]| format!("0x{}", v.concat());
    let od = odata(&zero);
    let sd = sdata([&zero; 5]);
    let cases: Vec<(String, String, String)> = vec![
        (oa.clone(), ot(&z0), od.clone()),
        (oa.clone(), ot(&mx), odata(&max)),
        (sa.clone(), st(&z0), sd.clone()),
        (sa.clone(), st(&mx), sdata([&max; 5])),
        (
            sa.clone(),
            st(&z0),
            sdata([&min_i, &max_i, &max, &max, &tick_neg]),
        ),
        (
            sa.clone(),
            st(&z0),
            sdata([&neg1, &neg1, &zero, &zero, &tick_dirty]),
        ),
        (
            sa.clone(),
            st(&z0),
            sdata([&zero, &zero, &zero, &zero, &min_i]),
        ),
        (oa.clone(), ot(&z0), format!("{od}00ff")),
        (oa.clone(), ot(&z0), format!("{od}zz")),
        (oa.clone(), ot(&z0), format!("{od}0")),
        (oa.clone(), ot(&z0), od[..od.len() - 2].to_string()),
        (oa.clone(), ot(&z0), "0x".into()),
        (oa.clone(), ot(&z0), String::new()),
        (oa.clone(), ot(&z0), od.replacen('0', "g", 2)),
        (oa.clone(), ot(&z0), od[2..].to_string()),
        (oa.clone(), ot(&z0), format!("0x{od}")),
        (oa.clone(), ot(&z0), odata(&"AB".repeat(32))),
        (oa.clone(), format!("{ot0},{z0},{z0}"), od.clone()),
        (oa.clone(), format!("{ot0},{z0},{z0},{z0},{z0}"), od.clone()),
        (oa.clone(), format!("{ot0},{z0},{z0},0x00"), od.clone()),
        (
            oa.clone(),
            format!("{ot0},{z0},{z0},0x{}", "zz".repeat(32)),
            od.clone(),
        ),
        (oa.clone(), "0x12".into(), od.clone()),
        (oa.clone(), z0.clone(), od.clone()),
        (oa.clone(), String::new(), od.clone()),
        (
            "0x1111111111111111111111111111111111111111".into(),
            ot(&z0),
            od.clone(),
        ),
        ("0x11".into(), ot(&z0), od.clone()),
        (sa.clone(), ot(&z0), od.clone()),
        (
            format!("0x{}", hex::encode_upper(order.addr)),
            ot(&z0),
            od.clone(),
        ),
    ];
    let text: String = cases
        .iter()
        .map(|(a, t, d)| format!("{a}|{t}|{d}\n"))
        .collect();
    std::fs::write(out_corpus, text).unwrap();
    println!("wrote {} edge cases", cases.len());
}

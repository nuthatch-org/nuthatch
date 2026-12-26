// usage: dec-rattle CORPUS REGISTRY PASSES [DUMP]
// The kernel and the corpus parsing are the very files rustc compiles.

mod flat;
mod io;

use std::time::Instant;

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let text = std::fs::read(&a[1]).unwrap();
    let reg = io::parse_registry(&std::fs::read_to_string(&a[2]).unwrap());
    let passes: usize = a[3].parse().unwrap();
    let refs = io::index_corpus(&text);
    let mut out = vec![0u8; refs.len() * flat::REC];
    let t = Instant::now();
    let mut acc = 0usize;
    for _ in 0..passes {
        acc += flat::decode_batch(std::hint::black_box(&text[..]), &reg, &refs, &mut out);
        std::hint::black_box(&out);
    }
    let ns = t.elapsed().as_nanos();
    println!(
        "passes={passes} logs={} accepted={acc} ns={ns}",
        refs.len() * passes
    );
    if a.len() > 4 {
        std::fs::write(&a[4], &out).unwrap();
    }
}

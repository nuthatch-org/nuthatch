// Flat batch log decoder kernel. The same file is compiled by rustc (harness) and by
// Rattle (rattle/main.rt). It mirrors what Nuthatch's decoder does with alloy for the two
// events in scope: no masking of dirty high bits, trailing data bytes ignored.
//
// Record layout (REC bytes, big-endian words):
//   [0] kind: 0 = no matching decoder, 1 = OrderFilled, 2 = Swap, 255 = rejected (error)
//   [1..21] emitter address
//   OrderFilled: 21 orderHash32, 53 maker20, 73 taker20, 93 side u64, 101 tokenId32,
//     133 makerAmountFilled32, 165 takerAmountFilled32, 197 fee32, 229 builder32, 261 metadata32
//   Swap: 21 sender20, 41 recipient20, 61 amount0 i256, 93 amount1 i256,
//     125 sqrtPriceX96 u256, 157 liquidity u128 (16), 173 tick i64

pub const REC: usize = 293;
pub const KIND_NONE: u8 = 0;
pub const KIND_ORDER: u8 = 1;
pub const KIND_SWAP: u8 = 2;
pub const KIND_ERR: u8 = 255;

/// Offsets and lengths of one log's hex strings inside a shared text buffer.
#[derive(Clone, Copy)]
pub struct LogRef {
    pub addr: (u32, u32),
    pub topics: [(u32, u32); 4],
    pub ntopics: u32,
    pub data: (u32, u32),
}

/// One registered decoder: (topic0, emitting address) selects the event shape.
#[derive(Clone, Copy)]
pub struct Entry {
    pub topic0: [u8; 32],
    pub addr: [u8; 20],
    pub kind: u8,
}

// The default is the same range-check chain as the Blood kernel. `lut` is the variant used to
// attribute speed to the algorithm rather than the compiler.
#[cfg(feature = "lut")]
const LUT: [u8; 256] = {
    let mut t = [0xffu8; 256];
    let mut i = 0;
    while i < 10 {
        t[b'0' as usize + i] = i as u8;
        i += 1;
    }
    let mut i = 0;
    while i < 6 {
        t[b'a' as usize + i] = 10 + i as u8;
        t[b'A' as usize + i] = 10 + i as u8;
        i += 1;
    }
    t
};

#[cfg(feature = "lut")]
#[inline(always)]
fn nibble(c: u8) -> u8 {
    LUT[c as usize]
}

// Branch-free arithmetic, so LLVM can auto-vectorize `unhex`.
#[cfg(feature = "autovec")]
#[inline(always)]
fn nibble(c: u8) -> u8 {
    let d = c.wrapping_sub(b'0');
    let a = (c | 0x20).wrapping_sub(b'a');
    let v = if a < 6 { a.wrapping_add(10) } else { 0xff };
    if d < 10 {
        d
    } else {
        v
    }
}

// The Blood kernel's source transcribed: an `if` chain here, an indexed loop in `unhex`.
#[cfg(feature = "literal")]
#[inline]
fn nibble(c: u8) -> u8 {
    if c >= b'0' && c <= b'9' {
        c - b'0'
    } else if c >= b'a' && c <= b'f' {
        c - b'a' + 10
    } else if c >= b'A' && c <= b'F' {
        c - b'A' + 10
    } else {
        0xff
    }
}

#[cfg(not(any(feature = "lut", feature = "autovec", feature = "literal")))]
#[inline]
fn nibble(c: u8) -> u8 {
    match c {
        b'0'..=b'9' => c - b'0',
        b'a'..=b'f' => c - b'a' + 10,
        b'A'..=b'F' => c - b'A' + 10,
        _ => 0xff,
    }
}

#[inline]
fn strip<'a>(mut s: &'a [u8]) -> &'a [u8] {
    while s.len() >= 2 && s[0] == b'0' && s[1] == b'x' {
        s = &s[2..];
    }
    s
}

#[inline]
fn span<'a>(text: &'a [u8], r: (u32, u32)) -> &'a [u8] {
    &text[r.0 as usize..(r.0 + r.1) as usize]
}

/// Decode hex into `out`; `s` must be exactly twice as long as `out`.
#[cfg_attr(feature = "autovec", inline(always))]
#[cfg_attr(not(feature = "autovec"), inline)]
fn unhex(s: &[u8], out: &mut [u8]) -> bool {
    if s.len() != out.len() * 2 {
        return false;
    }
    let mut bad = 0u8;
    #[cfg(any(feature = "autovec", feature = "literal"))]
    {
        let n = out.len();
        let s = &s[..n * 2];
        for i in 0..n {
            let h = nibble(s[2 * i]);
            let l = nibble(s[2 * i + 1]);
            bad |= h | l;
            out[i] = (h << 4) | (l & 0x0f);
        }
    }
    #[cfg(not(any(feature = "autovec", feature = "literal")))]
    for (o, p) in out.iter_mut().zip(s.chunks_exact(2)) {
        let h = nibble(p[0]);
        let l = nibble(p[1]);
        bad |= h | l;
        *o = (h << 4) | (l & 0x0f);
    }
    bad & 0xf0 == 0
}

#[inline]
fn saturate_u64(w: &[u8]) -> u64 {
    let mut hi = 0u8;
    for &b in &w[..24] {
        hi |= b;
    }
    if hi != 0 {
        return u64::MAX;
    }
    let mut v = 0u64;
    for &b in &w[24..32] {
        v = (v << 8) | b as u64;
    }
    v
}

#[inline]
fn saturate_i64(w: &[u8]) -> i64 {
    let neg = w[0] & 0x80 != 0;
    let fill = if neg { 0xffu8 } else { 0 };
    let mut v = 0u64;
    for &b in &w[24..32] {
        v = (v << 8) | b as u64;
    }
    let mut diff = 0u8;
    for &b in &w[..24] {
        diff |= b ^ fill;
    }
    if diff != 0 || (v >> 63 == 1) != neg {
        return if neg { i64::MIN } else { i64::MAX };
    }
    v as i64
}

fn reject(out: &mut [u8], kind: u8) -> u8 {
    out[..REC].fill(0);
    out[0] = kind;
    kind
}

/// Decode one log into `out[..REC]` and return its kind.
pub fn decode_one(text: &[u8], reg: &[Entry], l: &LogRef, out: &mut [u8]) -> u8 {
    if l.ntopics == 0 {
        return reject(out, KIND_NONE);
    }
    let mut t0 = [0u8; 32];
    let mut addr = [0u8; 20];
    if !unhex(strip(span(text, l.topics[0])), &mut t0)
        || !unhex(strip(span(text, l.addr)), &mut addr)
    {
        return reject(out, KIND_ERR);
    }
    let mut kind = KIND_NONE;
    for e in reg {
        if e.topic0 == t0 && e.addr == addr {
            kind = e.kind;
            break;
        }
    }
    if kind == KIND_NONE {
        return reject(out, KIND_NONE);
    }
    let want_topics = if kind == KIND_ORDER { 4 } else { 3 };
    // More than four topics never matches an event in scope (ntopics is kept unclamped).
    if l.ntopics != want_topics {
        return reject(out, KIND_ERR);
    }
    let mut t = [[0u8; 32]; 3];
    for i in 1..want_topics as usize {
        if !unhex(strip(span(text, l.topics[i])), &mut t[i - 1]) {
            return reject(out, KIND_ERR);
        }
    }
    let data = strip(span(text, l.data));
    let words = if kind == KIND_ORDER { 7 } else { 5 };
    if data.len() % 2 != 0 || data.len() < words * 64 {
        return reject(out, KIND_ERR);
    }
    let mut w = [[0u8; 32]; 7];
    for i in 0..words {
        if !unhex(&data[i * 64..(i + 1) * 64], &mut w[i]) {
            return reject(out, KIND_ERR);
        }
    }
    // hex::decode rejects a bad character anywhere, including in ignored trailing bytes.
    for &c in &data[words * 64..] {
        if nibble(c) == 0xff {
            return reject(out, KIND_ERR);
        }
    }
    let r = &mut out[..REC];
    r.fill(0);
    r[0] = kind;
    r[1..21].copy_from_slice(&addr);
    if kind == KIND_ORDER {
        r[21..53].copy_from_slice(&t[0]);
        r[53..73].copy_from_slice(&t[1][12..32]);
        r[73..93].copy_from_slice(&t[2][12..32]);
        r[93..101].copy_from_slice(&saturate_u64(&w[0]).to_be_bytes());
        for i in 1..7 {
            let at = 101 + (i - 1) * 32;
            r[at..at + 32].copy_from_slice(&w[i]);
        }
    } else {
        r[21..41].copy_from_slice(&t[0][12..32]);
        r[41..61].copy_from_slice(&t[1][12..32]);
        r[61..93].copy_from_slice(&w[0]);
        r[93..125].copy_from_slice(&w[1]);
        r[125..157].copy_from_slice(&w[2]);
        r[157..173].copy_from_slice(&w[3][16..32]);
        r[173..181].copy_from_slice(&saturate_i64(&w[4]).to_be_bytes());
    }
    kind
}

/// Decode every log into consecutive `REC`-sized records. Returns how many decoded to an event.
pub fn decode_batch(text: &[u8], reg: &[Entry], logs: &[LogRef], out: &mut [u8]) -> usize {
    let mut n = 0;
    for (i, l) in logs.iter().enumerate() {
        let k = decode_one(text, reg, l, &mut out[i * REC..(i + 1) * REC]);
        if k == KIND_ORDER || k == KIND_SWAP {
            n += 1;
        }
    }
    n
}

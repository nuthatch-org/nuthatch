//! Zero-allocation hex parsing for fixed-width EVM fields and a single-buffer path for `bytes`.
//!
//! Every log passes topics and addresses through here on the way to ABI decode; the `hex` crate's
//! general decoder allocates and branches more than this narrow case needs.

use anyhow::{anyhow, Result};

/// `NIBBLE[b]` is the value of hex digit `b`, or `0xff` when `b` is not a digit.
const NIBBLE: [u8; 256] = {
    let mut t = [0xff_u8; 256];
    let mut i = 0u8;
    while i < 10 {
        t[(b'0' + i) as usize] = i;
        i += 1;
    }
    let mut j = 0u8;
    while j < 6 {
        t[(b'a' + j) as usize] = 10 + j;
        t[(b'A' + j) as usize] = 10 + j;
        j += 1;
    }
    t
};

#[inline(always)]
fn pair(hi: u8, lo: u8) -> Result<u8> {
    let h = NIBBLE[hi as usize];
    let l = NIBBLE[lo as usize];
    if h == 0xff || l == 0xff {
        return Err(anyhow!("bad hex digit"));
    }
    Ok((h << 4) | l)
}

/// Strip repeated leading `0x`, matching `trim_start_matches("0x")` on the old decode path.
#[inline]
pub fn digits(s: &str) -> &str {
    s.trim_start_matches("0x")
}

/// Decode exactly `N` bytes from an even-length hex string (optional `0x` prefix).
pub fn decode_fixed<const N: usize>(s: &str) -> Result<[u8; N]> {
    let b = digits(s).as_bytes();
    if b.len() != N * 2 {
        return Err(anyhow!("expected {} hex digits, got {}", N * 2, b.len()));
    }
    #[cfg(feature = "blood-kernels")]
    if N == 20 || N == 32 {
        return blood_fixed(b);
    }
    rust_fixed(b)
}

#[cfg(feature = "blood-kernels")]
fn blood_fixed<const N: usize>(b: &[u8]) -> Result<[u8; N]> {
    unsafe extern "C" {
        fn nuthatch_fixed_hex(
            src: *const u8,
            len: usize,
            table: *const u8,
            entries: usize,
            dst: *mut u8,
            width: usize,
        ) -> u64;
    }
    let mut out = [0u8; N];
    // SAFETY: all three buffers live through this synchronous call. The kernel
    // receives their exact lengths and only writes to the distinct output.
    let ok = unsafe {
        nuthatch_fixed_hex(
            b.as_ptr(),
            b.len(),
            NIBBLE.as_ptr(),
            NIBBLE.len(),
            out.as_mut_ptr(),
            N,
        )
    };
    if ok != 1 {
        return Err(anyhow!("bad hex digit"));
    }
    Ok(out)
}

fn rust_fixed<const N: usize>(b: &[u8]) -> Result<[u8; N]> {
    let mut out = [0u8; N];
    for (i, slot) in out.iter_mut().enumerate() {
        *slot = pair(b[2 * i], b[2 * i + 1])?;
    }
    Ok(out)
}

/// Variable-length decode into a fresh `Vec` with one allocation sized exactly to the payload.
pub fn decode_vec(s: &str) -> Result<Vec<u8>> {
    let b = digits(s).as_bytes();
    if !b.len().is_multiple_of(2) {
        return Err(anyhow!("odd hex length"));
    }
    let n = b.len() / 2;
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        out.push(pair(b[2 * i], b[2 * i + 1])?);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::{Address, B256};
    use anyhow::Context;

    fn oracle_decode(s: &str) -> Result<Vec<u8>> {
        hex::decode(digits(s)).context("oracle hex")
    }

    #[test]
    fn fixed_width_matches_hex_crate() {
        let topic = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef";
        let addr = "0x00000000000000000000000000000000000000aa";
        assert_eq!(
            decode_fixed::<32>(topic).unwrap().as_slice(),
            oracle_decode(topic).unwrap()
        );
        assert_eq!(
            decode_fixed::<20>(addr).unwrap().as_slice(),
            oracle_decode(addr).unwrap()
        );
        assert_eq!(
            B256::from_slice(&decode_fixed::<32>(topic).unwrap()),
            B256::from_slice(&oracle_decode(topic).unwrap())
        );
        assert_eq!(
            Address::from_slice(&decode_fixed::<20>(addr).unwrap()),
            Address::from_slice(&oracle_decode(addr).unwrap())
        );
    }

    #[test]
    fn every_ascii_byte_at_every_fixed_width_position() {
        fn check<const N: usize>() {
            let mut input = "aF".repeat(N).into_bytes();
            for i in 0..input.len() {
                let original = input[i];
                for byte in 0..=127 {
                    input[i] = byte;
                    let s = std::str::from_utf8(&input).unwrap();
                    let actual = decode_fixed::<N>(s);
                    match hex::decode(s) {
                        Ok(expected) => assert_eq!(actual.unwrap().as_slice(), expected),
                        Err(_) => assert_eq!(actual.unwrap_err().to_string(), "bad hex digit"),
                    }
                }
                input[i] = original;
            }
        }
        check::<20>();
        check::<32>();
    }

    #[test]
    fn variable_length_matches_hex_crate() {
        for s in ["0x", "0x00", "0xdeadbeef"] {
            assert_eq!(decode_vec(s).unwrap(), oracle_decode(s).unwrap(), "{s}");
        }
        let payload = "0x".to_string() + &"ab".repeat(128);
        assert_eq!(
            decode_vec(&payload).unwrap(),
            oracle_decode(&payload).unwrap()
        );
    }

    #[test]
    fn rejects_bad_input_like_the_old_path() {
        assert!(decode_fixed::<32>("0xzz").is_err());
        assert!(decode_fixed::<32>("0x01").is_err());
        assert!(decode_fixed::<20>("0x0011").is_err());
        assert!(decode_vec("0x0").is_err());
        let mut bad = String::from("0x");
        bad.push_str(&"ab".repeat(31));
        bad.push('g');
        bad.push('0');
        assert_eq!(bad.len() - 2, 64);
        assert!(decode_fixed::<32>(&bad).is_err());
    }

    #[test]
    fn prefix_stripping_matches_trim_start_matches() {
        let inner = "ab".repeat(32);
        let doubled = format!("0x0x{inner}");
        assert_eq!(
            decode_fixed::<32>(&doubled).unwrap(),
            decode_fixed::<32>(&format!("0x{inner}")).unwrap()
        );
    }

    /// Deterministic pseudo-random even hex: bit-for-bit against the oracle on thousands of inputs.
    #[test]
    fn oracle_roundtrip_stream() {
        let mut x: u64 = 0x9e37_79b9_7f4a_7c15;
        for _ in 0..4_000 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            let nbytes = (x as usize % 64) + 1;
            let mut s = String::with_capacity(2 + nbytes * 2);
            s.push_str("0x");
            for j in 0..nbytes {
                let b = ((x.wrapping_add(j as u64 * 0x9e37)) & 0xff) as u8;
                s.push(hex_digit(b >> 4));
                s.push(hex_digit(b & 0xf));
            }
            assert_eq!(decode_vec(&s).unwrap(), oracle_decode(&s).unwrap(), "{s}");
            if nbytes == 32 {
                assert_eq!(
                    decode_fixed::<32>(&s).unwrap().as_slice(),
                    oracle_decode(&s).unwrap()
                );
            }
            if nbytes == 20 {
                assert_eq!(
                    decode_fixed::<20>(&s).unwrap().as_slice(),
                    oracle_decode(&s).unwrap()
                );
            }
        }
    }

    fn hex_digit(n: u8) -> char {
        const HEX: &[u8] = b"0123456789abcdef";
        HEX[(n & 0xf) as usize] as char
    }
}

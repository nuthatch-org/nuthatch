//! The Blood kernel over its C ABI. Only built with --features blood-decode.

use crate::flat::{Entry, LogRef, REC};

extern "C" {
    fn nut_blood_decode_batch(
        text: *const u8,
        text_len: usize,
        reg: *const u8,
        reg_len: usize,
        logs: *const u32,
        logs_len: usize,
        out: *mut u8,
        out_len: usize,
    ) -> u64;
    fn blood_last_trap_code() -> i32;
}

/// The flat arrays the Blood side takes, built once per corpus.
pub struct Batch {
    reg: Vec<u8>,
    logs: Vec<u32>,
    n: usize,
}

impl Batch {
    pub fn new(reg: &[Entry], logs: &[LogRef]) -> Batch {
        let mut r = Vec::new();
        for e in reg {
            r.extend_from_slice(&e.topic0);
            r.extend_from_slice(&e.addr);
            r.push(e.kind);
        }
        let mut l = Vec::with_capacity(logs.len() * 13);
        for x in logs {
            l.extend([x.addr.0, x.addr.1]);
            l.extend(x.topics.iter().flat_map(|t| [t.0, t.1]));
            l.extend([x.ntopics, x.data.0, x.data.1]);
        }
        Batch {
            reg: r,
            logs: l,
            n: logs.len(),
        }
    }

    /// Decode into `out` (`n * REC` bytes). `text` must be the corpus the spans index.
    /// An error carries Blood's trap code (a span outside `text`, for instance).
    pub fn decode(&self, text: &[u8], out: &mut [u8]) -> Result<usize, i32> {
        assert_eq!(out.len(), self.n * REC, "output size");
        // SAFETY: each pointer and length comes from a live slice, `out` is the only
        // mutable one and cannot alias the shared borrows, and Blood keeps no pointer.
        let ok = unsafe {
            nut_blood_decode_batch(
                text.as_ptr(),
                text.len(),
                self.reg.as_ptr(),
                self.reg.len(),
                self.logs.as_ptr(),
                self.logs.len(),
                out.as_mut_ptr(),
                out.len(),
            )
        };
        // SAFETY: no arguments; reads this thread's trap record.
        match unsafe { blood_last_trap_code() } {
            0 => Ok(ok as usize),
            code => Err(code),
        }
    }
}

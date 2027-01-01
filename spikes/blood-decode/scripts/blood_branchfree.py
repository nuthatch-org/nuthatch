#!/usr/bin/env python3
"""Replace the range-check `nibble` in a copy of the Blood kernel with the branch-free one."""
import re, sys

BRANCH_FREE = """fn nibble(c: u8) -> u8 {
    let d = c.wrapping_sub(48u8)
    let a = (c | 32u8).wrapping_sub(97u8)
    let v: u8 = if a < 6u8 { a.wrapping_add(10u8) } else { 255u8 }
    if d < 10u8 { d } else { v }
}
"""
path = sys.argv[1]
src, n = re.subn(r"fn nibble\(c: u8\) -> u8 \{.*?\n\}\n", BRANCH_FREE, open(path).read(), flags=re.S)
assert n == 1, "nibble not found"
open(path, "w").write(src)

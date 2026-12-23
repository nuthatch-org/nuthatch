#!/usr/bin/env python3
"""The top hot functions of a folded CPU sample, or the top allocation sites of a dhat profile (#3429).

    profile-summary.py cpu  <folded stacks> [--on-cpu <out>]
    profile-summary.py heap <dhat-heap.json>
"""

import collections
import json
import pathlib
import re
import sys

# macOS `sample` records every thread on a wall clock. `inferno-collapse-sample` drops most parked
# stacks, not all: a stack ending in one of these was waiting, not burning CPU.
WAITS = re.compile(
    r"^(__psynch_cvwait|__psynch_mutexwait|__ulock_wait2?|kevent(64)?|mach_msg2?_trap|"
    r"__workq_kernreturn|__semwait_signal|semaphore_wait(_timedwait)?_trap|__select|poll|swtch_pri|"
    r"start_wqthread)$"
)
# Waiting on the disk rather than on work: off-CPU too, but reported, since it is time the sync pays.
DISK = re.compile(r"^(__fcntl|fcntl|fsync|__fsync|fdatasync)$")
# `bench backfill` samples its own RSS by spawning `ps` where there is no /proc: the harness, not sync.
HARNESS = "nuthatch::bench::current_rss_kb"
OURS = re.compile(r"^<?&?nuthatch")
ROOT = pathlib.Path(__file__).resolve().parent.parent


def frame_name(frame):
    """`lib`symbol` from sample, without the library or the hash suffix."""
    return re.sub(r"::h[0-9a-f]{16}$", "", frame.split("`", 1)[-1])


def cpu(lines, top=3):
    selfs, callers = collections.Counter(), collections.defaultdict(collections.Counter)
    ours = collections.Counter()
    on_cpu, disk, harness, kept = 0, 0, 0, []
    for line in lines:
        stack, _, count = line.rstrip("\n").rpartition(" ")
        if not stack:
            continue
        count = int(count)
        frames = [frame_name(f) for f in stack.split(";")]
        leaf = frames[-1]
        if HARNESS in frames:
            harness += count
        elif DISK.match(leaf):
            disk += count
        elif not WAITS.match(leaf):
            on_cpu += count
            kept.append(line if line.endswith("\n") else line + "\n")
            selfs[leaf] += count
            caller = next((f for f in reversed(frames) if OURS.match(f)), "(no nuthatch frame)")
            callers[leaf][caller] += count
            ours[caller] += count

    def share(n):
        return round(100 * n / on_cpu, 1) if on_cpu else 0.0

    return {
        "samples_on_cpu": on_cpu,
        "samples_disk_wait": disk,
        "samples_bench_rss_sampler": harness,
        "top_self": [
            {"function": f, "percent": share(n), "called_from": callers[f].most_common(1)[0][0]}
            for f, n in selfs.most_common(top)
        ],
        # Self time plus whatever each calls outside nuthatch.
        "top_nuthatch": [
            {"function": f, "percent": share(n)} for f, n in ours.most_common(top * 2)
        ],
    }, kept


def symbol(frame):
    """A dhat ftbl entry is `0xADDR: symbol (file:line:col)`; inlined symbols carry no crate path."""
    body = frame.split(": ", 1)[-1]
    location = re.search(r" \(([^()]*?)(?::(\d+):\d+)?\)$", body)
    if not location:
        return body, "", ""
    return body[: location.start()], location.group(1), location.group(2)


def site_of(name, path, line):
    """`(function, file:line)` if the frame is workspace code, else None.

    dhat keeps the last three path components, so the root crate shows as `<checkout>/src/x.rs`
    (`tmp.*` for the patched copy) and a dependency as a bare `src/x.rs`.
    """
    checkout = re.match(r"^(tmp\.[^/]+|repo|nuthatch)/(?=src/)", path)
    local = path[checkout.end() :] if checkout else path
    nested = local.split("/")[0] != "src" or local.count("/") > 1
    # main.rs holds the global allocator, so it is under every allocation.
    if (checkout or nested) and local != "src/main.rs" and (ROOT / local).is_file():
        return name.split("<")[0] if name.startswith("{") else name, f"{local}:{line}"
    # LTO drops the location of some closures and leaves the full symbol.
    if OURS.match(name):
        return name, ""
    return None


def heap(profile, top=3):
    frames = [symbol(f) for f in profile["ftbl"]]
    sites = collections.defaultdict(collections.Counter)
    detail = {}
    for pp in profile["pps"]:
        stack = [frames[i] for i in pp["fs"]]  # innermost first
        found = next(((i, s) for i, f in enumerate(stack) if (s := site_of(*f))), None)
        index, key = found if found else (len(stack), ("(outside nuthatch)", ""))
        sites[key]["bytes"] += pp["tb"]
        sites[key]["blocks"] += pp["tbk"]
        sites[key]["peak_bytes"] += pp.get("gb", 0)
        # What the site called, in the stack behind most of its bytes.
        if pp["tb"] > detail.get(key, (-1, ""))[0]:
            callee = stack[index - 1][0] if found and index else ""
            detail[key] = (pp["tb"], callee[:80])
    total = {
        k: sum(s[k] for s in sites.values()) for k in ("bytes", "blocks", "peak_bytes")
    }

    def rows(metric):
        ordered = sorted(sites.items(), key=lambda kv: -kv[1][metric])[:top]
        return [
            {
                "function": key[0][:120],
                "at": key[1],
                "calls": detail[key][1],
                "bytes": s["bytes"],
                "blocks": s["blocks"],
                "peak_bytes": s["peak_bytes"],
                "percent": round(100 * s[metric] / total[metric], 1) if total[metric] else 0.0,
            }
            for key, s in ordered
        ]

    return {
        "total": total,
        "top_by_bytes": rows("bytes"),
        "top_by_blocks": rows("blocks"),
        "top_at_peak": rows("peak_bytes"),
    }


def main(argv):
    if len(argv) >= 3 and argv[1] == "cpu":
        with open(argv[2], encoding="utf-8") as f:
            summary, kept = cpu(f)
        if len(argv) == 5 and argv[3] == "--on-cpu":
            with open(argv[4], "w", encoding="utf-8") as out:
                out.writelines(kept)
    elif len(argv) == 3 and argv[1] == "heap":
        with open(argv[2], encoding="utf-8") as f:
            summary = heap(json.load(f))
    else:
        sys.exit(__doc__)
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main(sys.argv)

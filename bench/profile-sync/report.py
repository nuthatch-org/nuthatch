#!/usr/bin/env python3
"""Turn run.py's raw profiles into receipts.

usage: report.py cpu CPU_DIR OUT_DIR    folded stacks, flamegraph.svg (needs inferno), cpu-top.json
       report.py heap HEAP_DIR OUT_DIR BIN  dhat-summary.json (needs rustfilt; BIN.dSYM beside BIN)
"""
import bisect, collections, gzip, json, os, re, subprocess, sys

# A sample whose leaf is one of these is a thread going to sleep or waking: the CPU time since the
# last sample is real, but the stack says nothing about what spent it.
PARKED = re.compile(r"^(__psynch_cvwait|__psynch_mutexwait|kevent|__ulock_wait2?|semaphore_(timed)?wait_trap|"
                    r"__semwait_signal|mach_msg2_trap|__workq_kernreturn|swtch_pri|__select)$")


def short(name):
    """Drop generic arguments and hashes, keeping `<Type as Trait>::method` readable."""
    # `atos` leaves legacy mangling escapes in some names.
    for escape, char in (("$LT$", "<"), ("$GT$", ">"), ("$u7b$", "{"), ("$u7d$", "}"), ("$u20$", " "), ("$C$", ","),
                         ("..", "::")):
        name = name.replace(escape, char)
    name = re.sub(r"^_<", "<", re.sub(r"::h[0-9a-f]{16}$", "", name))
    out, depth = [], 0
    for i, c in enumerate(name):
        if c == "<" and i and (name[i - 1].isalnum() or name[i - 1] in "_:"):
            depth += 1
        elif c == "<" and depth:
            depth += 1
        elif c == ">" and depth and name[i - 1] != "-":
            depth -= 1
            continue
        if not depth:
            out.append(c)
    return "".join(out).replace("::::", "::").rstrip(":").replace(";", ",")


def cpu(src, out):
    profile = json.load(gzip.open(os.path.join(src, "profile.json.gz")))
    syms = json.load(open(os.path.join(src, "profile.json.syms.json")))
    strings = syms["string_table"]
    libs = {}
    for d in syms["data"]:
        table = d["symbol_table"]
        libs[d["debug_name"]] = (table, dict(d["known_addresses"]), sorted((e["rva"], i) for i, e in enumerate(table)))

    def resolve(lib, addr):
        """Function names at an address, outermost first, inlined frames included."""
        if lib not in libs:
            return [f"{lib}!?"]
        table, known, ordered = libs[lib]
        i = known.get(addr)
        if i is None:
            at = bisect.bisect_right(ordered, (addr, len(table))) - 1
            if at < 0 or addr >= ordered[at][0] + table[ordered[at][1]]["size"]:
                return [f"{lib}!?"]
            i = ordered[at][1]
        entry = table[i]
        frames = entry.get("frames") or [{"function": entry["symbol"]}]
        return [label(f, entry) for f in reversed(frames)]

    def label(frame, entry):
        # Line-tables debuginfo gives inlined frames no module path, so name them by source file.
        name = short(strings[frame.get("function", entry["symbol"])])
        if "file" not in frame:
            return name
        path = strings[frame["file"]]
        path = re.sub(r".*(registry/src/[^/]+|git/checkouts)/", "", path)
        path = re.sub(r".*(/rustc/[0-9a-f]+|lib/rustlib/src/rust)/(library/)?", "", path)
        path = re.sub(r".*/repo/", "nuthatch:", path).replace(";", ",")
        return f"{name} [{path}]"

    folded, parked = collections.Counter(), 0
    for t in profile["threads"]:
        stacks, frames, funcs, resources = t["stackTable"], t["frameTable"], t["funcTable"], t["resourceTable"]

        def names(frame):
            res = funcs["resource"][frames["func"][frame]]
            lib = None if res is None or res < 0 else resources["lib"][res]
            if lib is None:
                return ["?"]
            return resolve(profile["libs"][lib]["debugName"], frames["address"][frame])

        thread = re.sub(r"^Thread <\d+>$", "unnamed", re.sub(r"[-_]\d+$", "", t["name"]))
        for stack, delta in zip(t["samples"]["stack"], t["samples"]["threadCPUDelta"]):
            if not delta or stack is None:
                continue
            chain = []
            while stack is not None:
                chain.append(stacks["frame"][stack])
                stack = stacks["prefix"][stack]
            path = [n for f in reversed(chain) for n in names(f)]
            if PARKED.match(path[-1]):
                parked += delta
                continue
            folded[(thread, *path)] += delta

    total = sum(folded.values())
    self_t, incl, threads = collections.Counter(), collections.Counter(), collections.Counter()
    for path, w in folded.items():
        threads[path[0]] += w
        self_t[path[-1]] += w
        for name in set(path[1:]):
            incl[name] += w
    pct = lambda w: round(100 * w / total, 2)
    # The callers that account for most of each leaf, so `memmove` is not left anonymous.
    ours = re.compile(r"\[(nuthatch:|burrmill|dbsp|redb|serde|parquet|arrow|alloy|feldera|reqwest|hyper)")

    def callers(leaf):
        by = collections.Counter()
        for path, w in folded.items():
            if path[-1] == leaf:
                mine = [n for n in reversed(path[1:-1]) if "[nuthatch:" in n][:2]
                first = next((n for n in reversed(path[1:-1]) if ours.search(n)), "")
                by[" <- ".join(dict.fromkeys([first, *mine]))] += w
        return [{"via": k, "pct": pct(w)} for k, w in by.most_common(3)]

    # The pipeline stages, each with the share of it that is malloc and free.
    stages = {}
    for stage, frame in (("seal", "seal_range_inner "), ("getLogs fetch and parse", "nuthatch::rpc::Http"),
                         ("decode", "decode_window "), ("hot store window commit", "commit_window_with "),
                         ("tx index", "replace [nuthatch:src/tx_index"), ("hot store prune", "prune_and_set_meta "),
                         ("views (DBSP)", "step_to_commit ")):
        inside = {p: w for p, w in folded.items() if any(frame in n for n in p[1:])}
        stages[stage] = {"incl_pct": pct(sum(inside.values())),
                         "malloc_pct": pct(sum(w for p, w in inside.items() if "libsystem_malloc" in p[-1]))}
    top = {
        "stages": stages,
        "cpu_ms": round(total / 1000), "parked_ms_excluded": round(parked / 1000),
        "threads_pct": {k: pct(v) for k, v in threads.most_common(8)},
        "top_self": [{"fn": n, "self_pct": pct(w), "incl_pct": pct(incl[n]), "callers": callers(n)}
                     for n, w in self_t.most_common(15)],
        "top_nuthatch_inclusive": [{"fn": n, "incl_pct": pct(w), "self_pct": pct(self_t[n])}
                                   for n, w in incl.most_common() if "[nuthatch:" in n or n.startswith(("nuthatch", "<nuthatch"))][:40],
    }
    os.makedirs(out, exist_ok=True)
    json.dump(top, open(os.path.join(out, "cpu-top.json"), "w"), indent=1)
    lines = "".join(f"{';'.join(p)} {w}\n" for p, w in sorted(folded.items()))
    open(os.path.join(src, "folded.txt"), "w").write(lines)
    svg = subprocess.run(["inferno-flamegraph", "--title", "nuthatch dev: cold sync, CPU", "--countname", "us",
                          "--minwidth", "0.3"], input=lines.encode(), stdout=subprocess.PIPE, check=True).stdout
    open(os.path.join(out, "flamegraph.svg"), "wb").write(svg)


def symbolise(d, binary):
    """macOS: dhat's own names lack lines and inlined frames, so ask `atos`, which reads the dSYM.

    The load slide is not recorded: it is the one page offset that puts every return address inside
    the symbol dhat named for it.
    """
    ranges = collections.defaultdict(list)
    syms = []
    for line in subprocess.check_output(["nm", "-n", binary], text=True, errors="replace").splitlines():
        part = line.split(None, 2)
        if len(part) == 3 and part[1] in "tT":
            syms.append((int(part[0], 16), part[2]))
    demangled = subprocess.run(["rustfilt"], input="\n".join(n.removeprefix("_") for _, n in syms),  # Mach-O adds an underscore
                               text=True, stdout=subprocess.PIPE, check=True).stdout.splitlines()
    for (start, _), (end, _), name in zip(syms, syms[1:], demangled):
        ranges[re.sub(r"::h[0-9a-f]{16}$", "", name)].append((start, end))
    parsed = [re.match(r"0x([0-9a-f]+): (.*) \(", f) for f in d["ftbl"]]
    slides = None
    for m in parsed:
        hits = m and ranges.get(re.sub(r"::h[0-9a-f]{16}$", "", m.group(2)))
        if not hits or len(hits) != 1:
            continue
        address, (start, end) = int(m.group(1), 16), hits[0]
        fits = set(range((address - end + 0x3fff) & ~0x3fff, address - start + 1, 0x4000))
        if slides is None:
            slides = fits
        elif slides & fits:
            slides &= fits
        if len(slides) == 1:
            break
    if not slides or len(slides) != 1:
        sys.exit("could not recover the load slide")
    addresses = [hex(int(m.group(1), 16) - 1) for m in parsed if m]
    dwarf = os.path.join(binary + ".dSYM", "Contents/Resources/DWARF")
    text = subprocess.check_output(
        ["atos", "-o", os.path.join(dwarf, os.listdir(dwarf)[0]), "-l", hex(0x100000000 + slides.pop()), "-i",
         "-fullPath", *addresses], text=True)
    chains = iter([c.splitlines() for c in text.strip().split("\n\n")])
    out = []
    for raw, m in zip(d["ftbl"], parsed):
        lines = next(chains) if m else []
        frames = []
        for line in lines:
            got = re.match(r"(.*) \(in [^)]*\) \((.*):(\d+)\)$", line)
            if not got:
                frames.append((re.sub(r" \(in .*", "", line), ""))
                continue
            name, path, number = got.groups()
            path = re.sub(r".*(registry/src/[^/]+|git/checkouts)/", "", path)
            path = re.sub(r".*(/rustc/[0-9a-f]+|lib/rustlib/src/rust)/(library/)?", "rust:", path)
            frames.append((name, f"{path.replace(os.getcwd() + '/', '')}:{number}"))
        out.append(frames or [(raw, "")])
    return out


def ours(name, at):
    """A frame in this repository's own code, other than the allocator shim under every allocation."""
    return bool(re.match(r"(src|core/src|decode/src|seal/src|window/src)/", at)) and not name.startswith("__")


def heap(src, out, binary):
    d = json.load(open(os.path.join(src, "dhat-heap.json")))
    chains = symbolise(d, binary)

    def stack(pp):
        return [(n, at) for i in pp["fs"] for n, at in chains[i]
                if not at.startswith("dhat-") and "dhat::" not in n and n != "[root]"]

    def show(frame):
        return f"{short(frame[0])} ({frame[1]})" if frame[1] else short(frame[0])

    def site(pp):
        """The innermost frame of our own code, and failing that the outermost one recorded."""
        frames = stack(pp)
        mine = next((f for f in frames if ours(*f)), None)
        if mine:
            return show(mine)
        return f"(no nuthatch frame) {show(frames[-1])}" if frames else "?"

    pps = d["pps"]
    sites = {}
    for pp in pps:
        s = sites.setdefault(site(pp), {"bytes": 0, "blocks": 0, "biggest": pp})
        s["bytes"] += pp["tb"]
        s["blocks"] += pp["tbk"]
        if pp["tb"] > s["biggest"]["tb"]:
            s["biggest"] = pp
    totals = {"bytes": sum(p["tb"] for p in pps), "blocks": sum(p["tbk"] for p in pps),
              "at_tgmax_bytes": sum(p["gb"] for p in pps), "at_tgmax_blocks": sum(p["gbk"] for p in pps)}

    # Whose data structure it was: one site's line can hide that several are the same thing.
    libraries = {}
    for pp in pps:
        paths = [at for _, at in stack(pp)]
        lib = next((l for l in ("redb", "parquet", "serde_json", "dbsp") if any(a.startswith(l + "-") for a in paths)),
                   "other")
        got = libraries.setdefault(lib, {"bytes_pct": 0, "blocks_pct": 0})
        got["bytes_pct"] += 100 * pp["tb"] / totals["bytes"]
        got["blocks_pct"] += 100 * pp["tbk"] / totals["blocks"]
    libraries = {k: {m: round(v, 2) for m, v in g.items()} for k, g in libraries.items()}

    def ranked(key):
        return [{"site": name, "bytes": s["bytes"], "blocks": s["blocks"],
                 "bytes_pct": round(100 * s["bytes"] / totals["bytes"], 2),
                 "blocks_pct": round(100 * s["blocks"] / totals["blocks"], 2),
                 "biggest_stack": [show(f) for f in stack(s["biggest"])][:40]}
                for name, s in sorted(sites.items(), key=lambda kv: -kv[1][key])[:10]]

    peak = [{"site": site(p), "bytes": p["gb"], "blocks": p["gbk"], "stack": [show(f) for f in stack(p)][:24]}
            for p in sorted(pps, key=lambda p: -p["gb"])[:5]]
    os.makedirs(out, exist_ok=True)
    json.dump({"totals": totals, "by_library": libraries, "by_bytes": ranked("bytes"), "by_blocks": ranked("blocks"), "at_peak": peak},
              open(os.path.join(out, "dhat-summary.json"), "w"), indent=1)


if __name__ == "__main__":
    if sys.argv[1] == "cpu":
        cpu(*sys.argv[2:4])
    else:
        heap(*sys.argv[2:5])

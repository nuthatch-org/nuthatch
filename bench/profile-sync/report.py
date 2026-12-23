#!/usr/bin/env python3
"""Turn run.py's raw profiles into receipts.

usage: report.py cpu CPU_DIR OUT_DIR    folded stacks, flamegraph.svg (needs inferno), cpu-top.json
       report.py heap HEAP_DIR OUT_DIR BIN  dhat-summary.json (needs rustfilt; BIN.dSYM beside BIN)
"""
import bisect, collections, ctypes, functools, gzip, json, os, platform, re, subprocess, sys

# A sample whose leaf is one of these is a thread going to sleep or waking: the CPU time since the
# last sample is real, but the stack says nothing about what spent it.
PARKED = re.compile(r"^(__psynch_cvwait|__psynch_mutexwait|kevent|__ulock_wait2?|semaphore_(timed)?wait_trap|"
                    r"__semwait_signal|mach_msg2_trap|__workq_kernreturn|swtch_pri|__select)$")


ROOT = os.path.realpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..")) + "/"
# A function of one of our crates, for frames that carry no source path.
CRATE = re.compile(r"^<?(dyn )?nuthatch(_[a-z0-9_]+)?::")


def source(path):
    """`nuthatch:<repo path>` for our own files, else the path from its crate or the Rust source root."""
    if path.startswith(ROOT) and not path.startswith(ROOT + "target/"):
        return "nuthatch:" + path[len(ROOT):]
    path = re.sub(r".*(registry/src/[^/]+|git/checkouts)/", "", path)
    return re.sub(r".*(/rustc/[0-9a-f]+|lib/rustlib/src/rust)/(library/)?", "rust:", path).replace(";", ",")


def is_ours(label):
    return "[nuthatch:" in label or bool(CRATE.match(label))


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


def in_malloc(leaf):
    """samply leaves the system allocator unsymbolised (`libsystem_malloc.dylib!?`)."""
    return leaf.startswith("libsystem_malloc") or "jemalloc" in leaf or "tikv_jemalloc" in leaf


def system_symbol(path, rva):
    """samply names no frame of a dyld-shared-cache library; ask this machine's copy through dladdr."""
    if platform.system() != "Darwin" or not path.startswith(("/usr/lib/", "/System/")):
        return None

    class Info(ctypes.Structure):
        _fields_ = [("fname", ctypes.c_char_p), ("fbase", ctypes.c_void_p),
                    ("sname", ctypes.c_char_p), ("saddr", ctypes.c_void_p)]

    try:
        ctypes.CDLL(path)
    except OSError:
        return None
    system = ctypes.CDLL(None)
    system._dyld_get_image_name.restype = ctypes.c_char_p
    system._dyld_get_image_header.restype = ctypes.c_void_p
    for i in range(system._dyld_image_count()):
        if system._dyld_get_image_name(i).decode() == path:
            info = Info()
            at = ctypes.c_void_p(system._dyld_get_image_header(i) + rva)
            return info.sname.decode() if system.dladdr(at, ctypes.byref(info)) and info.sname else None
    return None


def cpu(src, out):
    profile = json.load(gzip.open(os.path.join(src, "profile.json.gz")))
    syms = json.load(open(os.path.join(src, "profile.json.syms.json")))
    strings = syms["string_table"]
    libs = {}
    for d in syms["data"]:
        table = d["symbol_table"]
        libs[d["debug_name"]] = (table, dict(d["known_addresses"]), sorted((e["rva"], i) for i, e in enumerate(table)))

    lines_at = {}  # label -> Counter of source lines, filled as leaves are weighed

    paths = {l["debugName"]: l["path"] for l in profile["libs"]}
    system = functools.lru_cache(maxsize=None)(lambda lib, addr: system_symbol(paths[lib], addr))

    def resolve(lib, addr):
        """(label, line) for each function at an address, outermost first, inlined frames included."""
        if lib.startswith("libsystem_") and system(lib, addr):
            return [(f"{lib}!{system(lib, addr)}", None)]
        if lib not in libs:
            return [(f"{lib}!?", None)]
        table, known, ordered = libs[lib]
        i = known.get(addr)
        if i is None:
            at = bisect.bisect_right(ordered, (addr, len(table))) - 1
            if at < 0 or addr >= ordered[at][0] + table[ordered[at][1]]["size"]:
                return [(f"{lib}!?", None)]
            i = ordered[at][1]
        entry = table[i]
        frames = entry.get("frames") or [{"function": entry["symbol"]}]
        return [(label(f, entry), f.get("line")) for f in reversed(frames)]

    def label(frame, entry):
        function = frame.get("function")
        name = short(strings[entry["symbol"] if function is None else function])
        if frame.get("file") is None:
            return name
        return f"{name} [{source(strings[frame['file']])}]"

    folded, parked = collections.Counter(), 0
    for t in profile["threads"]:
        stacks, frames, funcs, resources = t["stackTable"], t["frameTable"], t["funcTable"], t["resourceTable"]

        def names(frame):
            res = funcs["resource"][frames["func"][frame]]
            lib = None if res is None or res < 0 else resources["lib"][res]
            if lib is None:
                return [("?", None)]
            return resolve(profile["libs"][lib]["debugName"], frames["address"][frame])

        thread = re.sub(r"^Thread <\d+>$", "unnamed", re.sub(r"[-_]\d+$", "", t["name"]))
        for stack, delta in zip(t["samples"]["stack"], t["samples"]["threadCPUDelta"]):
            if not delta or stack is None:
                continue
            chain = []
            while stack is not None:
                chain.append(stacks["frame"][stack])
                stack = stacks["prefix"][stack]
            resolved = [n for f in reversed(chain) for n in names(f)]
            path = [n for n, _ in resolved]
            if PARKED.match(path[-1].rpartition("!")[2]):
                parked += delta
                continue
            lines_at.setdefault(path[-1], collections.Counter())[resolved[-1][1]] += delta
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
    library = re.compile(r"\[(burrmill|dbsp|redb|serde|parquet|arrow|alloy|feldera|reqwest|hyper)")

    def callers(leaf):
        by = collections.Counter()
        for path, w in folded.items():
            if path[-1] == leaf:
                mine = [n for n in reversed(path[1:-1]) if is_ours(n)][:2]
                first = next((n for n in reversed(path[1:-1]) if is_ours(n) or library.search(n)), "")
                by[" <- ".join(dict.fromkeys([first, *mine]))] += w
        return [{"via": k, "pct": pct(w)} for k, w in by.most_common(3)]

    # The pipeline stages, each with the share of it that is malloc and free.
    stages = {}
    for stage, frame in (("seal", "seal_range_inner "), ("RPC fetch and parse", "nuthatch_core::rpc::"),
                         ("decode", "decode_window "), ("hot store window commit", "commit_window_with "),
                         ("tx index", "[nuthatch:src/tx_index"), ("hot store prune", "prune_and_set_meta "),
                         ("views (DBSP)", "step_to_commit ")):
        inside = {p: w for p, w in folded.items() if any(frame in n for n in p[1:])}
        stages[stage] = {"incl_pct": pct(sum(inside.values())),
                         "malloc_pct": pct(sum(w for p, w in inside.items() if in_malloc(p[-1])))}
    top = {
        "stages": stages,
        "cpu_ms": round(total / 1000), "parked_ms_excluded": round(parked / 1000),
        "threads_pct": {k: pct(v) for k, v in threads.most_common(8)},
        "malloc_self_pct": pct(sum(w for n, w in self_t.items() if in_malloc(n))),
        "top_self": [{"fn": n, "self_pct": pct(w), "incl_pct": pct(incl[n]), "callers": callers(n),
                      "lines": [[line, pct(x)] for line, x in lines_at[n].most_common(3)]}
                     for n, w in self_t.most_common(15)],
        "top_nuthatch_inclusive": [{"fn": n, "incl_pct": pct(w), "self_pct": pct(self_t[n])}
                                   for n, w in incl.most_common() if is_ours(n)][:40],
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
    # A vote, not an intersection: one name that matches the wrong symbol must not decide it.
    votes, hit = collections.Counter(), 0
    for m in parsed:
        hits = m and ranges.get(re.sub(r"::h[0-9a-f]{16}$", "", m.group(2)))
        if not hits or len(hits) != 1:
            continue
        address, (start, end) = int(m.group(1), 16), hits[0]
        votes.update(range((address - end + 0x3fff) & ~0x3fff, address - start + 1, 0x4000))
        hit += 1
    best = votes.most_common(2)
    if not best or (len(best) > 1 and best[0][1] == best[1][1]):
        sys.exit("could not recover the load slide")
    slide = best[0][0]
    print(f"load slide {slide:#x}: {best[0][1]} of {hit} uniquely named frames agree", file=sys.stderr)
    addresses = [hex(int(m.group(1), 16) - 1) for m in parsed if m]
    dwarf = os.path.join(binary + ".dSYM", "Contents/Resources/DWARF")
    atos = ["atos", "-o", os.path.join(dwarf, os.listdir(dwarf)[0]), "-l", hex(0x100000000 + slide), "-i",
            "-fullPath"]
    # In batches: a real sync has more addresses than one argument list holds.
    groups = []
    for at in range(0, len(addresses), 1000):
        text = subprocess.check_output([*atos, *addresses[at:at + 1000]], text=True)
        groups += [c.splitlines() for c in text.strip().split("\n\n")]
    if len(groups) != len(addresses):
        sys.exit(f"atos answered {len(groups)} of {len(addresses)} addresses")
    chains = iter(groups)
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
            frames.append((name, f"{source(path)}:{number}"))
        out.append(frames or [(raw, "")])
    return out


def ours(name, at):
    """A frame in this repository's own code, other than the allocator shim under every allocation."""
    shim = "__rust" in name or "__rdl" in name or "GlobalAlloc" in name or "dhat" in name
    return (at.startswith("nuthatch:") or bool(CRATE.match(short(name)))) and not shim


def heap(src, out, binary):
    d = json.load(open(os.path.join(src, "dhat-heap.json")))
    chains = symbolise(d, binary)

    def stack(pp):
        return [(n, at) for i in pp["fs"] for n, at in chains[i]
                if not at.startswith("dhat-") and "dhat::" not in n and "__rustc" not in n and n != "[root]"]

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
        s = sites.setdefault(site(pp), {"bytes": 0, "blocks": 0, "at_tgmax": 0, "biggest": pp})
        s["bytes"] += pp["tb"]
        s["blocks"] += pp["tbk"]
        s["at_tgmax"] += pp["gb"]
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

    # Inclusive, like the CPU report's stages: everything allocated beneath each function.
    stages = {}
    for stage, frame in (("seal", "::seal_range_inner"), ("decode", "::decode_window"),
                         ("RPC fetch and parse", "nuthatch_core::rpc::"), ("hot store window commit", "::commit_window_with"),
                         ("tx index", "nuthatch::tx_index::"), ("hot store prune", "::prune_and_set_meta")):
        inside = [p for p in pps if any(frame in short(n) for n, _ in stack(p))]
        stages[stage] = {"bytes_pct": round(100 * sum(p["tb"] for p in inside) / totals["bytes"], 2),
                         "blocks_pct": round(100 * sum(p["tbk"] for p in inside) / totals["blocks"], 2)}

    def ranked(key):
        return [{"site": name, "bytes": s["bytes"], "blocks": s["blocks"], "at_tgmax_bytes": s["at_tgmax"],
                 "bytes_pct": round(100 * s["bytes"] / totals["bytes"], 2),
                 "blocks_pct": round(100 * s["blocks"] / totals["blocks"], 2),
                 "biggest_stack": [show(f) for f in stack(s["biggest"])][:40]}
                for name, s in sorted(sites.items(), key=lambda kv: -kv[1][key])[:10]]

    peak = [{"site": site(p), "bytes": p["gb"], "blocks": p["gbk"], "stack": [show(f) for f in stack(p)][:24]}
            for p in sorted(pps, key=lambda p: -p["gb"])[:5]]
    os.makedirs(out, exist_ok=True)
    json.dump({"totals": totals, "by_library": libraries, "stages": stages, "by_bytes": ranked("bytes"), "by_blocks": ranked("blocks"), "at_peak": peak},
              open(os.path.join(out, "dhat-summary.json"), "w"), indent=1)


if __name__ == "__main__":
    if sys.argv[1] == "cpu":
        cpu(*sys.argv[2:4])
    else:
        heap(*sys.argv[2:5])

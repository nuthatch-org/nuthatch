#!/usr/bin/env python3
"""Run every decoder n times, interleaved, on the same corpus. Usage:
bench.py OUT_DIR CORPUS REGISTRY RESULTS_DIR [--runs 10] [--passes 10] [--cpu 2]
Times are the decode loop only (each program times itself); peak RSS is the whole process."""
import json, os, statistics, subprocess, sys, time

def opt(name, default):
    return int(sys.argv[sys.argv.index(name) + 1]) if name in sys.argv else default

out, corpus, reg, results = sys.argv[1:5]
runs, passes, cpu = opt("--runs", 10), opt("--passes", 10), opt("--cpu", 2)
os.makedirs(results, exist_ok=True)

def rust(binary, which="flat"):
    return [f"{out}/{binary}", "bench", which, corpus, reg, str(passes)]

def prog(binary):
    return [f"{out}/{binary}", corpus, reg, str(passes)]

IMPLS = {
    "rust-nuthatch": rust("harness", "nuthatch"),
    "rust-flat": rust("harness"),
    "rust-flat-v3": rust("harness-v3"),
    "rust-flat-lut-v3": rust("harness-lut-v3"),
    "rust-literal-v3": rust("harness-literal-v3"),
    "rust-autovec": rust("harness-autovec"),
    "rust-autovec-v3": rust("harness-autovec-v3"),
    "rust-autovec-v3-oc": rust("harness-autovec-v3-oc"),
    "blood": prog("dec-blood"),
    "blood-branchfree": prog("dec-blood-bf"),
    "blood-ffi": rust("harness-ffi", "ffi"),
    "rattle": prog("dec-rattle"),
    "rattle-autovec": prog("dec-rattle-autovec"),
    "rattle-literal": prog("dec-rattle-literal"),
}

def run(cmd):
    p = subprocess.Popen(["taskset", "-c", str(cpu)] + cmd, stdout=subprocess.PIPE, text=True)
    text = p.stdout.read()
    _, status, ru = os.wait4(p.pid, 0)
    p.returncode = os.waitstatus_to_exitcode(status)
    if p.returncode != 0:
        raise SystemExit(f"{cmd} exited {p.returncode}: {text}")
    kv = dict(x.split("=") for x in text.split())
    return kv, ru.ru_maxrss

size = os.path.getsize(corpus)
raw, names = [], list(IMPLS)
for i in range(runs):
    # Rotate the order so no decoder always runs first or after the same neighbour.
    for name in names[i % len(names):] + names[: i % len(names)]:
        load = os.getloadavg()[0]
        kv, rss = run(IMPLS[name])
        raw.append({"round": i, "impl": name, "ns": int(kv["ns"]), "logs": int(kv["logs"]),
                    "accepted": int(kv["accepted"]), "peak_rss_kib": rss, "load1": load,
                    "stdout": " ".join(f"{k}={v}" for k, v in kv.items()), "time": time.strftime("%H:%M:%S")})
        print(f"round {i + 1}/{runs} {name:18s} {int(kv['ns']) / 1e9:.3f}s load={load:.1f}", file=sys.stderr)

allocs = {}
for name, cmd in (("rust-nuthatch", [f"{out}/harness-alloc", "bench", "nuthatch", corpus, reg, "1"]),
                  ("rust-flat", [f"{out}/harness-alloc", "bench", "flat", corpus, reg, "1"])):
    kv, _ = run(cmd)
    allocs[name] = int(kv["heap_allocs"]) / int(kv["logs"])
kv, _ = run([f"{out}/dec-blood", corpus, reg, "1"])
allocs["blood"] = int(kv["heap_allocs"]) / int(kv["logs"])

def pct(v, q):
    s = sorted(v)
    k = (len(s) - 1) * q
    lo = int(k)
    return s[lo] + (s[min(lo + 1, len(s) - 1)] - s[lo]) * (k - lo)

summary = {}
for name in names:
    r = [x for x in raw if x["impl"] == name]
    s = [x["ns"] / 1e9 for x in r]
    med = statistics.median(s)
    summary[name] = {"runs": len(s), "median_s": med, "min_s": min(s), "max_s": max(s), "p95_s": pct(s, 0.95),
                     "logs": r[0]["logs"], "logs_per_s": r[0]["logs"] / med,
                     "input_mb_per_s": size * passes / 1e6 / med,
                     "peak_rss_mib": statistics.median(x["peak_rss_kib"] for x in r) / 1024,
                     "allocs_per_log": allocs.get(name)}

json.dump(raw, open(f"{results}/raw.json", "w"), indent=1)
json.dump(summary, open(f"{results}/summary.json", "w"), indent=1)
lines = ["| decoder | median s | min | max | p95 | logs/s | input MB/s | peak RSS MiB | allocs/log |",
         "|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
for n, s in summary.items():
    a = "n/m" if s["allocs_per_log"] is None else f"{s['allocs_per_log']:.2f}"
    lines.append(f"| {n} | {s['median_s']:.3f} | {s['min_s']:.3f} | {s['max_s']:.3f} | {s['p95_s']:.3f} | "
                 f"{s['logs_per_s']:,.0f} | {s['input_mb_per_s']:,.0f} | {s['peak_rss_mib']:.0f} | {a} |")
table = "\n".join(lines) + "\n"
open(f"{results}/table.md", "w").write(table)
print(table)

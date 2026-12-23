#!/usr/bin/env python3
"""Sync the recorded range with a release nuthatch against replay.py, and measure it (#3429).

usage: run.py time|cpu|heap [--bin PATH] [--data DIR] [--corpus real|dense|nomatch] [--runs N] --out DIR

  time: N cold syncs (empty nest) and N warm restarts (populated nest); wall, CPU, peak RSS
  cpu:  one cold sync under `samply`; writes profile.json.gz
  heap: one cold sync of a `--features dhat-heap` build; writes dhat-heap.json

Without --bin it builds `--profile profiling` itself and leaves the binary (and on macOS its dSYM) in OUT.
"""
import argparse, json, os, platform, re, shutil, signal, statistics, subprocess, sys, tempfile, time

HERE = os.path.dirname(os.path.abspath(__file__))
COLD_DONE = re.compile(r"caught up to tip")
WARM_DONE = re.compile(r"at tip block=|caught up to tip")
RPC_PORT, API_PORT = 18545, 18288
ENV = {k: v for k, v in os.environ.items() if not k.startswith("NUTHATCH_") and k != "RUST_LOG"}
ENV["NO_COLOR"] = "1"


def command(binary, nest):
    return [binary, "dev", "--dir", nest, "--rpc", f"http://127.0.0.1:{RPC_PORT}",
            "--listen", f"127.0.0.1:{API_PORT}"]


def until(proc, marker):
    """Read the child's log up to the line that says it is done."""
    log = []
    for line in proc.stdout:
        log.append(line)
        if marker.search(line):
            return line, log
    sys.exit("nuthatch ended before it was done:\n" + "".join(log[-20:]))


def fresh_nest(parent):
    nest = tempfile.mkdtemp(dir=parent)
    shutil.copytree(os.path.join(HERE, "nest"), nest, dirs_exist_ok=True)
    return nest


def sync(binary, nest, marker):
    start = time.monotonic()
    proc = subprocess.Popen(command(binary, nest), env=ENV, cwd=nest, text=True,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    line, _ = until(proc, marker)
    wall = time.monotonic() - start
    proc.send_signal(signal.SIGINT)
    proc.stdout.read()
    _, status, usage = os.wait4(proc.pid, 0)
    proc.returncode = os.waitstatus_to_exitcode(status)
    if proc.returncode != 0:
        sys.exit(f"nuthatch exited {proc.returncode}")
    events = re.search(r"- (\d+) events", line)
    rss = usage.ru_maxrss * (1 if platform.system() == "Darwin" else 1024)
    return {"wall_s": wall, "cpu_s": usage.ru_utime + usage.ru_stime, "peak_rss_mib": rss / 2**20,
            "events": int(events.group(1)) if events else None}


def build(what, out):
    """`--profile profiling` keeps the symbols `release` strips."""
    root = os.path.realpath(os.path.join(HERE, "..", ".."))
    cmd = ["cargo", "build", "--profile", "profiling", "--bin", "nuthatch"]
    if what == "heap":
        cmd += ["--features", "dhat-heap"]
    subprocess.run(cmd, cwd=root, check=True)
    target = os.path.join(root, os.environ.get("CARGO_TARGET_DIR", "target"), "profiling", "nuthatch")
    binary = os.path.join(out, "nuthatch")
    shutil.copy2(target, binary)
    if platform.system() == "Darwin":
        # The line tables live in the object files until dsymutil collects them.
        subprocess.run(["dsymutil", target, "-o", binary + ".dSYM"], check=True, stderr=subprocess.DEVNULL)
    return binary


def summary(rows):
    """Median of all runs, and again without Tukey outliers on wall time."""
    walls = [r["wall_s"] for r in rows]
    q1, _, q3 = statistics.quantiles(walls, n=4) if len(walls) > 1 else (walls[0],) * 3
    lo, hi = q1 - 1.5 * (q3 - q1), q3 + 1.5 * (q3 - q1)
    kept = [r for r in rows if lo <= r["wall_s"] <= hi]

    def medians(rs):
        out = {k: round(statistics.median(r[k] for r in rs), 3) for k in ("wall_s", "cpu_s", "peak_rss_mib")}
        out["wall_min_s"] = round(min(r["wall_s"] for r in rs), 3)
        out["wall_max_s"] = round(max(r["wall_s"] for r in rs), 3)
        out["n"] = len(rs)
        return out

    return {"all": medians(rows), "without_outliers": medians(kept), "outliers": len(rows) - len(kept)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("what", choices=["time", "cpu", "heap"])
    ap.add_argument("--bin")
    ap.add_argument("--data", default="target/profile-sync/data")
    ap.add_argument("--corpus", default="real", choices=["real", "dense", "nomatch"])
    ap.add_argument("--runs", type=int, default=10)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    out = os.path.abspath(a.out)
    os.makedirs(out, exist_ok=True)
    binary = os.path.abspath(a.bin) if a.bin else build(a.what, out)

    server = subprocess.Popen(
        [sys.executable, "-I", os.path.join(HERE, "replay.py"), os.path.abspath(a.data), str(RPC_PORT), a.corpus],
        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
    scratch = tempfile.mkdtemp(prefix="profile-sync-")
    try:
        if server.stdout.readline().strip() != "ready":
            sys.exit("replay server did not start")
        if a.what == "time":
            sync(binary, fresh_nest(scratch), COLD_DONE)  # discarded: first launch of a new binary
            cold, warm = [], []
            for i in range(a.runs):
                nest = fresh_nest(scratch)
                cold.append(sync(binary, nest, COLD_DONE))
                warm.append(sync(binary, nest, WARM_DONE))
                shutil.rmtree(nest)
                print(f"run {i + 1}: cold {cold[-1]['wall_s']:.2f}s warm {warm[-1]['wall_s']:.2f}s", flush=True)
            result = {"corpus": a.corpus, "events": sorted({r["events"] for r in cold}, key=str),
                      "cold": summary(cold), "warm": summary(warm), "runs": {"cold": cold, "warm": warm}}
            with open(os.path.join(out, f"time-{a.corpus}.json"), "w") as f:
                json.dump(result, f, indent=1)
            print(json.dumps({k: result[k] for k in ("corpus", "events", "cold", "warm")}))
        elif a.what == "heap":
            nest = fresh_nest(scratch)
            print(sync(binary, nest, COLD_DONE))
            shutil.copy(os.path.join(nest, "dhat-heap.json"), os.path.join(out, "dhat-heap.json"))
        else:
            nest = fresh_nest(scratch)
            profile = os.path.join(out, "profile.json.gz")
            proc = subprocess.Popen(
                ["samply", "record", "--save-only", "--unstable-presymbolicate", "-r", "4000",
                 "-o", profile, "--", *command(binary, nest)],
                env=ENV, cwd=nest, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            line, _ = until(proc, COLD_DONE)
            print(line.strip())
            child = subprocess.check_output(["pgrep", "-P", str(proc.pid)], text=True).split()[0]
            os.kill(int(child), signal.SIGINT)
            print(proc.stdout.read()[-600:])
            proc.wait()
    finally:
        server.terminate()
        shutil.rmtree(scratch, ignore_errors=True)


if __name__ == "__main__":
    main()

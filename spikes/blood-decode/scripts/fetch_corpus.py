#!/usr/bin/env python3
"""Fetch real OrderFilled and Uniswap V3 Swap logs from public RPC into the corpus format:
address|topic0,topic1,...|data (one log per line). Usage: fetch_corpus.py OUT_DIR
Block ranges are pinned below so a re-run returns the same logs."""
import json, sys, time, urllib.request, hashlib, os

# Each set reads its JSON-RPC URL from an environment variable (space separated for failover).
# The URL is never written out: it can carry an API key.
SOURCES = [
    # name, env var, addresses, first block, target logs, step, topic0
    ("polymarket", "POLYGON_RPC_URL",
     ["0xe111180000d2663c0091e4f400237545b87b996b", "0xe2222d279d744050d28e00520010520000310f59"],
     90_177_536, 90_000, 20, "0xd543adfd945773f1a62f74f0ee55a5e3b9b1a28262980ba90b1a89f2ea84d8ee"),
    ("univ3", "ETH_RPC_URL",
     ["0x88e6a0c2ddd26feeb64f039a2c41296fcb3f5640"],
     22_000_000, 30_000, 1000, "0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67"),
]

def call(rpcs, method, params):
    last = "no response"
    for attempt in range(40):
        url = rpcs[attempt % len(rpcs)]
        req = urllib.request.Request(url, data=json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode(),
                                     headers={"Content-Type": "application/json", "User-Agent": "decode-bench/0.1"})
        try:
            with urllib.request.urlopen(req, timeout=40) as r:
                body = json.load(r)
            if "result" in body:
                return body["result"]
            last = f"rpc error {body.get('error', {}).get('code')}"
        except Exception as e:
            last = type(e).__name__  # never the message: it can contain the URL
        time.sleep(min(0.5 * (attempt + 1), 8))
    raise RuntimeError(f"{method} failed after 40 attempts, last: {last}")

def main():
    out_dir = sys.argv[1]
    os.makedirs(out_dir, exist_ok=True)
    meta = {}
    with open(os.path.join(out_dir, "corpus.txt"), "w") as out:
        for name, env, addrs, start, target, step, topic0 in SOURCES:
            rpcs = os.environ[env].split()
            n, block = 0, start
            while n < target:
                logs = call(rpcs, "eth_getLogs", [{"address": addrs, "topics": [topic0], "fromBlock": hex(block), "toBlock": hex(block + step - 1)}])
                for l in logs:
                    if n >= target:
                        break
                    out.write(f"{l['address']}|{','.join(l['topics'])}|{l['data']}\n")
                    n += 1
                block += step
                print(f"{name}: {n} logs at block {block}", file=sys.stderr, end="\r")
            meta[name] = {"logs": n, "from_block": start, "to_block": block - 1, "addresses": addrs, "topic0": topic0}
            print(file=sys.stderr)
    h = hashlib.sha256(open(os.path.join(out_dir, "corpus.txt"), "rb").read()).hexdigest()
    meta["sha256"] = h
    json.dump(meta, open(os.path.join(out_dir, "provenance.json"), "w"), indent=1)
    print(h)

main()

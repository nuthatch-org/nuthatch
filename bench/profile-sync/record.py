#!/usr/bin/env python3
"""Record mainnet blocks and logs for the profile-sync replay. Keyless public RPC; no secrets.

usage: record.py OUT_DIR
"""
import gzip, hashlib, json, os, sys, time, urllib.request

FROM, TO = 26690001, 26692000
ADDRESSES = [
    "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48",  # USDC
    "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2",  # WETH
    "0x88e6a0c2ddd26feeb64f039a2c41296fcb3f5640",  # Uniswap v3 USDC/WETH 0.05%
]
HEADERS_RPC = os.environ.get("HEADERS_RPC", "https://rpc.mevblocker.io")
LOGS_RPC = os.environ.get("LOGS_RPC", "https://mainnet.gateway.tenderly.co")


def post(url, body):
    req = urllib.request.Request(
        url, json.dumps(body).encode(),
        {"content-type": "application/json", "user-agent": "bench-recorder"})
    for attempt in range(8):
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                out = json.load(r)
            items = out if isinstance(out, list) else [out]
            if all(i.get("result") is not None for i in items):
                return out
        except Exception as e:  # never echo the URL: an override may carry a key
            print(f"retry {attempt}: {type(e).__name__}", file=sys.stderr)
        time.sleep(2 + attempt * 2)
    sys.exit("an RPC request failed eight times")


def call(i, method, params):
    return {"jsonrpc": "2.0", "id": i, "method": method, "params": params}


def main(out):
    os.makedirs(out, exist_ok=True)
    blocks = []
    for lo in range(FROM, TO + 1, 50):
        ns = range(lo, min(lo + 50, TO + 1))
        got = post(HEADERS_RPC, [call(n, "eth_getBlockByNumber", [hex(n), False]) for n in ns])
        blocks += [i["result"] for i in sorted(got, key=lambda i: i["id"])]
        print(f"headers {len(blocks)}", file=sys.stderr)
        time.sleep(0.2)
    logs = []
    for lo in range(FROM, TO + 1, 50):
        flt = {"fromBlock": hex(lo), "toBlock": hex(min(lo + 49, TO)), "address": ADDRESSES}
        logs += post(LOGS_RPC, call(1, "eth_getLogs", [flt]))["result"]
        print(f"logs {len(logs)}", file=sys.stderr)
        time.sleep(0.2)
    for name, data in (("blocks.json.gz", blocks), ("logs.json.gz", logs)):
        raw = json.dumps(data, sort_keys=True, separators=(",", ":")).encode()
        with open(os.path.join(out, name), "wb") as f:
            f.write(gzip.compress(raw, mtime=0))
        print(f"{name} sha256(json)={hashlib.sha256(raw).hexdigest()} items={len(data)}")


if __name__ == "__main__":
    main(sys.argv[1])

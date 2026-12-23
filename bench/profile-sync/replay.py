#!/usr/bin/env python3
"""Serve a recording from record.py as JSON-RPC. Answers are pre-serialised, so the server stays cheap.

usage: replay.py DATA_DIR PORT [real|dense|nomatch]
  dense:   every log four times over
  nomatch: every topic0 replaced by one no ABI declares, and topic filters ignored
"""
import gzip, json, os, sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

data, port = sys.argv[1], int(sys.argv[2])
mode = sys.argv[3] if len(sys.argv) > 3 else "real"
dump = lambda v: json.dumps(v, separators=(",", ":"))


def load(name):
    with gzip.open(os.path.join(data, name)) as f:
        return json.load(f)


blocks = {int(b["number"], 16): b for b in load("blocks.json.gz")}
full = {n: dump(b) for n, b in blocks.items()}
TIP = max(blocks)
logs = {n: [] for n in blocks}
for log in sorted(load("logs.json.gz"), key=lambda l: (int(l["blockNumber"], 16), int(l["logIndex"], 16))):
    n = int(log["blockNumber"], 16)
    if mode == "nomatch" and log["topics"]:
        log["topics"][0] = "0x" + "ee" * 32
    copies = 4 if mode == "dense" else 1
    for c in range(copies):
        if copies > 1:
            log = dict(log, logIndex=hex(int(log["logIndex"], 16) + (100_000 if c else 0)))
        logs[n].append((log["address"], (log["topics"] or [""])[0], dump(log)))


def number(tag):
    if tag in ("latest", "pending", None):
        return TIP
    if tag in ("finalized", "safe"):
        return TIP - 64
    if tag == "earliest":
        return min(blocks)
    return int(tag, 16)


def as_set(v):
    if v is None or v == []:
        return None
    return {x.lower() for x in ([v] if isinstance(v, str) else v)}


seen = set()


def answer(req):
    method, params = req.get("method"), req.get("params") or []
    if method not in seen:
        seen.add(method)
        print(f"first {method} {dump(params)[:400]}", file=sys.stderr, flush=True)
    result = None
    if method == "eth_chainId":
        result = '"0x1"'
    elif method == "eth_blockNumber":
        result = f'"{hex(TIP)}"'
    elif method == "eth_getBlockByNumber":
        result = full.get(number(params[0]), "null")
    elif method == "eth_getLogs":
        flt = params[0]
        addresses = as_set(flt.get("address"))
        topics = None if mode == "nomatch" else as_set((flt.get("topics") or [None])[0])
        lo, hi = number(flt.get("fromBlock")), number(flt.get("toBlock"))
        result = "[" + ",".join(
            raw for n in range(lo, hi + 1) for a, t, raw in logs.get(n, ())
            if (addresses is None or a in addresses) and (topics is None or t in topics)) + "]"
    rid = dump(req.get("id"))
    if result is None:
        return f'{{"jsonrpc":"2.0","id":{rid},"error":{{"code":-32601,"message":"not recorded"}}}}'
    return f'{{"jsonrpc":"2.0","id":{rid},"result":{result}}}'


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def do_POST(self):
        req = json.loads(self.rfile.read(int(self.headers["content-length"])))
        body = ("[" + ",".join(map(answer, req)) + "]" if isinstance(req, list) else answer(req)).encode()
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
print("ready", flush=True)
server.serve_forever()

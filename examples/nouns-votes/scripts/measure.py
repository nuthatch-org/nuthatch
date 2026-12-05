#!/usr/bin/env python3
"""Time delegated-vote reads at block B by RPC, subgraph and Nuthatch, and check them against each other.

Env: NUTHATCH_RPC (mainnet, GraphOps or Alchemy), B, BIN, NEST, OUT. The URL is never printed.
"""
import http.client, json, os, subprocess, sys, time, urllib.parse

TOKEN = "0x9c8ff314c9bc7f6e59a9d9225fb22946427edc03"
MULTICALL3 = "0xcA11bde05977b3631167028862bE2a173976CA11"
SUBGRAPH = "https://api.goldsky.com/api/public/project_clnbcoajmebxn33wdbt98f439/subgraphs/nouns-mainnet/1.0.0/gn"
ISSUE = ["0x65599970af18eea5f4ec0b82f23b018fd15ebd11", "0x86030dbbce1c771ff6622c20455cd3619aa93c05",
         "0x99635729e1402847cd2ce4933688bcf7211fdd7e", "0x83fcfe8ba2fece9578f0bbafed4ebf5e915045b9",
         "0xae65e700f3f8904ac1007d47a5309dd26f8146c0", "0xae7f458667f1b30746354abc3157907d9f6fd15e",
         "0x75ca7ad7a0088f131abe8c11afec969ff15c3f73"]
RPC = os.environ["NUTHATCH_RPC"]
B = int(os.environ["B"])
BIN, NEST, OUT = os.environ["BIN"], os.environ["NEST"], os.environ["OUT"]
PORT = 8471
SQL_MAX_BYTES = 16 * 1024  # nuthatch 5.25.3 refuses a longer /sql statement

class Client:
    def __init__(self, url):
        u = urllib.parse.urlsplit(url)
        cls = http.client.HTTPSConnection if u.scheme == "https" else http.client.HTTPConnection
        self.c = cls(u.netloc, timeout=120)
        self.path = (u.path or "/") + ("?" + u.query if u.query else "")

    def post(self, body):
        self.c.request("POST", self.path, json.dumps(body), {"Content-Type": "application/json", "User-Agent": "measure/1"})
        r = self.c.getresponse()
        data = r.read()
        if r.status != 200:
            sys.exit(f"HTTP {r.status} from {self.c.host}")
        return json.loads(data)

    def call(self, to, data):
        r = self.post({"jsonrpc": "2.0", "id": 1, "method": "eth_call", "params": [{"to": to, "data": data}, "latest"]})
        if "result" not in r:
            sys.exit(f"eth_call error code {r.get('error', {}).get('code')}")
        return r["result"]

def word(n):
    return format(n, "064x")

def current_votes(addrs):
    c = Client(RPC)
    return {a: int(c.call(TOKEN, "0xb4b5ea57" + a[2:].rjust(64, "0")), 16) for a in addrs}

def prior_votes(addrs, chunk=500):
    c, out = Client(RPC), {}
    for i in range(0, len(addrs), chunk):
        part = addrs[i:i + chunk]
        items = []
        for a in part:
            cd = "782d6fe1" + a[2:].rjust(64, "0") + word(B)
            items.append(TOKEN[2:].rjust(64, "0") + word(0) + word(96) + word(len(cd) // 2) + cd.ljust(192, "0"))
        offs, pos = [], 32 * len(items)
        for it in items:
            offs.append(word(pos))
            pos += len(it) // 2
        res = c.call(MULTICALL3, "0x82ad56cb" + word(32) + word(len(items)) + "".join(offs) + "".join(items))[2:]
        w = lambda byte: int(res[byte * 2:byte * 2 + 64], 16)
        base = w(0) + 32
        assert w(w(0)) == len(part)
        for j, a in enumerate(part):
            t = base + w(base + 32 * j)
            assert w(t) == 1 and w(t + 64) == 32, "multicall entry failed"
            out[a] = w(t + 96)
    return out

def subgraph(addrs):
    c, out = Client(SUBGRAPH), {a: 0 for a in addrs}
    for i in range(0, len(addrs), 500):
        q = "{delegates(first:1000,block:{number:%d},where:{id_in:%s}){id delegatedVotesRaw}}" % (B, json.dumps(addrs[i:i + 500]))
        r = c.post({"query": q})
        if "data" not in r:
            sys.exit("subgraph error: " + json.dumps(r)[:300])
        out.update({d["id"]: int(d["delegatedVotesRaw"]) for d in r["data"]["delegates"]})
    return out

def sql_raw(q):
    c = http.client.HTTPConnection("127.0.0.1", PORT, timeout=120)
    c.request("POST", "/sql", json.dumps({"q": q, "max_rows": 50000}), {"Content-Type": "application/json"})
    r = c.getresponse()
    return r.status, r.read()

def sql(q):
    status, data = sql_raw(q)
    if status != 200:
        sys.exit(f"sql HTTP {status}: {data[:300]}")
    d = json.loads(data)
    assert not d["truncated"] and not d["degraded"], "truncated or degraded"
    return d["rows"]

def votes_sql(addrs=None):
    who = "delegate IN (%s) AND " % ",".join(f"'{a}'" for a in addrs) if addrs else ""
    return ("SELECT delegate, votes FROM delegate_vote_ranges WHERE %sfrom_block <= %d "
            "AND (to_block IS NULL OR to_block > %d)") % (who, B, B)

def fits(addrs):
    return len(votes_sql(addrs)) <= SQL_MAX_BYTES

def nuthatch(addrs):
    """One statement: an IN list while it fits, else every delegate at B, filtered here."""
    out = {a: 0 for a in addrs}
    rows = sql(votes_sql(addrs if fits(addrs) else None))
    out.update({r["delegate"]: int(r["votes"]) for r in rows if r["delegate"] in out})
    return out

def start():
    t = time.time()
    p = subprocess.Popen([BIN, "dev", "--dir", NEST, "--listen", f"127.0.0.1:{PORT}", "--poll-interval", "5m"],
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
    while time.time() - t < 180:
        try:
            c = http.client.HTTPConnection("127.0.0.1", PORT, timeout=5)
            c.request("GET", "/ready")
            r = c.getresponse()
            d = json.loads(r.read())
            if r.status == 200 and d["last_block"] >= B:
                return p, time.time() - t, d
        except (OSError, ValueError):
            pass
        time.sleep(0.2)
    p.terminate()
    sys.exit("nest not ready at B")

def stop(p):
    p.terminate()
    p.wait(60)

def drop_page_cache():
    os.sync()
    for root, _, files in os.walk(NEST):
        for f in files:
            fd = os.open(os.path.join(root, f), os.O_RDONLY)
            os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
            os.close(fd)

def timed(fn, arg):
    t = time.perf_counter()
    r = fn(arg)
    return r, round((time.perf_counter() - t) * 1000, 1)

def dump(name, obj):
    with open(os.path.join(OUT, name), "w") as f:
        json.dump(obj, f, indent=1)

def main():
    p, ready_s, ready = start()
    found = set()
    for table, col in [("delegate_votes_changed", "delegate"), ("delegate_changed", '"toDelegate"'), ("delegate_changed", '"fromDelegate"')]:
        found |= {r["a"] for r in sql(f"SELECT DISTINCT {col} AS a FROM nouns_token__{table} WHERE block_number <= {B}")}
    found.discard("0x" + "0" * 40)
    addrs = ISSUE + sorted(found - set(ISSUE))
    counts = sql(" UNION ALL ".join(
        f"SELECT '{t}' AS t, count(*) AS n FROM nouns_token__{t} WHERE block_number <= {B}"
        for t in ["delegate_changed", "delegate_votes_changed", "transfer", "noun_created", "approval", "approval_for_all"]))
    dump("addresses.json", addrs)
    chain, nh = prior_votes(addrs), nuthatch(addrs)
    sg = subgraph(addrs)
    refused = {}
    for n in (350, 360, 500):
        status, data = sql_raw(votes_sql(addrs[:n]))
        refused[n] = {"statement_bytes": len(votes_sql(addrs[:n])), "http": status, "body": "" if status == 200 else data[:300].decode()}
    dump("sql-length-limit.json", refused)
    mism = lambda got: [{"address": a, "chain": chain[a], "got": got[a]} for a in addrs if got[a] != chain[a]]
    corr = {"B": B, "addresses": len(addrs), "delegates_discovered": len(found), "nonzero_at_B": sum(v > 0 for v in chain.values()),
            "votes_sum_at_B": sum(chain.values()), "nuthatch_mismatches": mism(nh), "subgraph_mismatches": mism(sg),
            "event_counts_to_B": counts, "nest_ready": ready}
    dump("correctness.json", corr)
    print(json.dumps({k: (v if "mismatches" not in k else len(v)) for k, v in corr.items() if k != "nest_ready"}), flush=True)
    stop(p)

    sizes = [n for n in [1, 7, 100, 500] if n <= len(addrs)] + [len(addrs)]
    runs = []
    for run in (1, 2, 3):
        for n in sizes:
            s = addrs[:n]
            s = addrs[:n]
            row = {"run": run, "n": n, "nuthatch_statement": "in-list" if fits(s) else "all-delegates"}
            p, ready_s, _ = start()
            drop_page_cache()
            r, row["nuthatch_cold_ms"] = timed(nuthatch, s)
            _, row["nuthatch_repeat_ms"] = timed(nuthatch, s)
            row["restart_to_ready_s"] = round(ready_s, 1)
            stop(p)
            assert r == {a: chain[a] for a in s}
            r, row["multicall_priorvotes_ms"] = timed(prior_votes, s)
            assert r == {a: chain[a] for a in s}
            r, row["subgraph_ms"] = timed(subgraph, s)
            row["subgraph_mismatches"] = sum(r[a] != chain[a] for a in s)
            if n <= 500:
                _, row["current_votes_sequential_ms"] = timed(current_votes, s)
            runs.append(row)
            dump("query-runs.json", runs)
            print(json.dumps(row), flush=True)

if __name__ == "__main__":
    main()

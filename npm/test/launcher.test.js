"use strict";

const assert = require("node:assert/strict");
const { execFileSync, spawn } = require("node:child_process");
const crypto = require("node:crypto");
const fs = require("node:fs");
const http = require("node:http");
const os = require("node:os");
const path = require("node:path");
const test = require("node:test");

const PKG = path.join(__dirname, "..");
const VERSION = require("../package.json").version;

// A stand-in release: a tarball holding a `nuthatch` that echoes its arguments and exits 3.
function fakeRelease(script = '#!/bin/sh\necho "fake nuthatch $*"\nexit 3\n') {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "nuthatch-npm-release-"));
  fs.writeFileSync(path.join(dir, "nuthatch"), script, { mode: 0o755 });
  execFileSync("tar", ["-czf", path.join(dir, "release.tar.gz"), "-C", dir, "nuthatch"]);
  const tarball = fs.readFileSync(path.join(dir, "release.tar.gz"));
  return { tarball, digest: crypto.createHash("sha256").update(tarball).digest("hex") };
}

const ASSETS = ["aarch64-apple-darwin", "x86_64-apple-darwin", "x86_64-unknown-linux-gnu", "x86_64-unknown-linux-musl", "aarch64-unknown-linux-gnu"];

// A copy of the package as published. `sums` is the checksums.json content: an object (serialised),
// a raw string (written verbatim) or null (no file at all).
function publishedPkg(sums) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "nuthatch-npm-pkg-"));
  fs.mkdirSync(path.join(dir, "bin"));
  fs.copyFileSync(path.join(PKG, "bin", "nuthatch.js"), path.join(dir, "bin", "nuthatch.js"));
  fs.copyFileSync(path.join(PKG, "bin", "pm-export.js"), path.join(dir, "bin", "pm-export.js"));
  fs.copyFileSync(path.join(PKG, "package.json"), path.join(dir, "package.json"));
  if (sums !== null) {
    fs.writeFileSync(path.join(dir, "checksums.json"), typeof sums === "string" ? sums : JSON.stringify(sums));
  }
  return dir;
}

function sumsFor(digest) {
  return Object.fromEntries(ASSETS.map((t) => [`nuthatch-${t}.tar.gz`, digest]));
}

function serve(tarball, sidecar) {
  const hits = [];
  const server = http.createServer((req, res) => {
    hits.push(req.url);
    const m = req.url.match(/^\/v([^/]+)\/(nuthatch-[a-z0-9_-]+\.tar\.gz)(\.sha256)?$/);
    if (!m || m[1] !== VERSION) {
      res.writeHead(404).end();
      return;
    }
    res.writeHead(200).end(m[3] ? `${sidecar}  ${m[2]}\n` : tarball);
  });
  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () => resolve({ server, hits, url: `http://127.0.0.1:${server.address().port}` }));
  });
}

function run(pkgDir, env, args) {
  return new Promise((resolve) => {
    const child = spawn(process.execPath, [path.join(pkgDir, "bin", "nuthatch.js"), ...args], {
      env: { ...process.env, ...env },
    });
    let stdout = "";
    let stderr = "";
    child.stdout.on("data", (d) => (stdout += d));
    child.stderr.on("data", (d) => (stderr += d));
    child.on("exit", (code) => resolve({ code, stdout, stderr }));
  });
}

function cachedBinaries(cache) {
  if (!fs.existsSync(cache)) return [];
  return fs.readdirSync(cache, { recursive: true }).filter((p) => path.basename(p) === "nuthatch");
}

test("downloads once, verifies, runs the binary and passes its exit code through", async (t) => {
  const { tarball, digest } = fakeRelease();
  const { server, hits, url } = await serve(tarball, digest);
  t.after(() => server.close());
  const cache = fs.mkdtempSync(path.join(os.tmpdir(), "nuthatch-npm-cache-"));
  const env = { NUTHATCH_NPM_RELEASE_URL: url, NUTHATCH_NPM_CACHE: cache };
  const pkgDir = publishedPkg(sumsFor(digest));

  const first = await run(pkgDir, env, ["mcp", "--url", "http://127.0.0.1:8288"]);
  assert.equal(first.code, 3, first.stderr);
  assert.equal(first.stdout, "fake nuthatch mcp --url http://127.0.0.1:8288\n");
  assert.match(first.stderr, new RegExp(`verified sha256 ${digest}`));
  assert.equal(hits.length, 2);

  const second = await run(pkgDir, env, ["--version"]);
  assert.equal(second.stdout, "fake nuthatch --version\n");
  assert.equal(second.stderr, "");
  assert.equal(hits.length, 2, "the cached binary is reused");
});

test("tells the binary it was launched through npx, whatever the caller's environment says", async (t) => {
  const { tarball, digest } = fakeRelease('#!/bin/sh\necho "via=$NUTHATCH_INVOKED_VIA"\n');
  const { server, url } = await serve(tarball, digest);
  t.after(() => server.close());
  const cache = fs.mkdtempSync(path.join(os.tmpdir(), "nuthatch-npm-cache-"));
  const env = { NUTHATCH_NPM_RELEASE_URL: url, NUTHATCH_NPM_CACHE: cache, NUTHATCH_INVOKED_VIA: "something-else" };
  const r = await run(publishedPkg(sumsFor(digest)), env, ["--version"]);
  assert.equal(r.code, 0, r.stderr);
  assert.equal(r.stdout, "via=npx\n");
});

test("refuses a tarball that does not match its .sha256, and caches nothing", async (t) => {
  const { tarball, digest } = fakeRelease();
  const { server, url } = await serve(tarball, "0".repeat(64));
  t.after(() => server.close());
  const cache = fs.mkdtempSync(path.join(os.tmpdir(), "nuthatch-npm-cache-"));

  const r = await run(publishedPkg(sumsFor(digest)), { NUTHATCH_NPM_RELEASE_URL: url, NUTHATCH_NPM_CACHE: cache }, []);
  assert.equal(r.code, 1);
  assert.equal(r.stdout, "");
  assert.match(r.stderr, /refusing to run it/);
  assert.deepEqual(cachedBinaries(cache), []);
});

test("refuses a release whose tarball and .sha256 both changed after the package was published", async (t) => {
  const { tarball, digest } = fakeRelease();
  const { server, url } = await serve(tarball, digest);
  t.after(() => server.close());
  const published = fs.mkdtempSync(path.join(os.tmpdir(), "nuthatch-npm-pkg-"));
  fs.mkdirSync(path.join(published, "bin"));
  fs.copyFileSync(path.join(PKG, "bin", "nuthatch.js"), path.join(published, "bin", "nuthatch.js"));
  fs.copyFileSync(path.join(PKG, "package.json"), path.join(published, "package.json"));
  const assets = ["aarch64-apple-darwin", "x86_64-apple-darwin", "x86_64-unknown-linux-gnu", "x86_64-unknown-linux-musl", "aarch64-unknown-linux-gnu"];
  fs.writeFileSync(
    path.join(published, "checksums.json"),
    JSON.stringify(Object.fromEntries(assets.map((t) => [`nuthatch-${t}.tar.gz`, "1".repeat(64)]))),
  );
  const cache = fs.mkdtempSync(path.join(os.tmpdir(), "nuthatch-npm-cache-"));

  const r = await run(published, { NUTHATCH_NPM_RELEASE_URL: url, NUTHATCH_NPM_CACHE: cache }, ["--version"]);
  assert.equal(r.code, 1);
  assert.match(r.stderr, /published with 1{64}/);
  assert.deepEqual(cachedBinaries(cache), []);
});

test("checksums.js pins every target the launcher maps to, and refuses a release missing one", () => {
  const sums = fs.mkdtempSync(path.join(os.tmpdir(), "nuthatch-npm-sums-"));
  const script = path.join(PKG, "scripts", "checksums.js");
  const targets = ["aarch64-apple-darwin", "x86_64-apple-darwin", "x86_64-unknown-linux-gnu", "x86_64-unknown-linux-musl"];
  for (const [i, t] of targets.entries()) {
    fs.writeFileSync(path.join(sums, `nuthatch-${t}.tar.gz.sha256`), `${String(i).repeat(64)}  nuthatch-${t}.tar.gz\n`);
  }
  assert.throws(() => execFileSync(process.execPath, [script, sums], { stdio: "pipe" }), /aarch64-unknown-linux-gnu/);

  fs.writeFileSync(path.join(sums, "nuthatch-aarch64-unknown-linux-gnu.tar.gz.sha256"), `${"f".repeat(64)}  x\n`);
  fs.writeFileSync(path.join(sums, "nuthatch-graph-aarch64-apple-darwin.tar.gz.sha256"), `${"e".repeat(64)}  x\n`);
  const out = JSON.parse(execFileSync(process.execPath, [script, sums]));
  assert.equal(Object.keys(out).length, 5);
  assert.equal(out["nuthatch-aarch64-unknown-linux-gnu.tar.gz"], "f".repeat(64));
  assert.equal(out["nuthatch-aarch64-apple-darwin.tar.gz"], "0".repeat(64));
});

test("says plainly when the release is not there", async (t) => {
  const { tarball, digest } = fakeRelease();
  const { server, url } = await serve(tarball, digest);
  t.after(() => server.close());
  const cache = fs.mkdtempSync(path.join(os.tmpdir(), "nuthatch-npm-cache-"));

  const r = await run(publishedPkg(sumsFor(digest)), { NUTHATCH_NPM_RELEASE_URL: `${url}/missing`, NUTHATCH_NPM_CACHE: cache }, []);
  assert.equal(r.code, 1);
  assert.match(r.stderr, /HTTP 404/);
});

for (const [name, sums] of [
  ["is missing", null],
  ["is not valid JSON", "{not json"],
  ["is JSON null", "null"],
  ["has no entry for the asset", {}],
  ["has a non-SHA-256 entry", sumsFor("abc")],
]) {
  test(`fails closed, without downloading, when checksums.json ${name}`, async (t) => {
    const { tarball, digest } = fakeRelease();
    // The release publishes a matching .sha256 beside the tarball: that must not be trusted alone.
    const { server, hits, url } = await serve(tarball, digest);
    t.after(() => server.close());
    const cache = fs.mkdtempSync(path.join(os.tmpdir(), "nuthatch-npm-cache-"));

    const r = await run(publishedPkg(sums), { NUTHATCH_NPM_RELEASE_URL: url, NUTHATCH_NPM_CACHE: cache }, ["--version"]);
    assert.equal(r.code, 1, r.stderr);
    assert.equal(r.stdout, "");
    assert.match(r.stderr, /checksums\.json/);
    assert.deepEqual(hits, []);
    assert.deepEqual(cachedBinaries(cache), []);
  });
}

const market = "demo-market";
const parquetName = `${market}.parquet`;
const parquet = fs.readFileSync(path.join(__dirname,
  "../../tests/fixtures/xatu/canonical_execution_block/4/26462624.parquet"));
const sha = (bytes) => crypto.createHash("sha256").update(bytes).digest("hex");
const checksum = (bytes) => `${sha(bytes)}  ${parquetName}\n`;

function exportHost(files) {
  const hits = [];
  const server = http.createServer((req, res) => {
    hits.push(req.url);
    const file = files[req.url];
    if (!file) return void res.writeHead(404).end();
    const { bytes, headers = { "Content-Length": Buffer.byteLength(file.bytes) } } = file;
    res.writeHead(200, headers).write(bytes);
    res.end();
  });
  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () => resolve({
      server, hits, url: `http://127.0.0.1:${server.address().port}/pm/`,
    }));
  });
}

async function runExport(t, files, existingParquet) {
  const { server, hits, url } = await exportHost(files);
  t.after(() => server.close());
  const cwd = fs.mkdtempSync(path.join(os.tmpdir(), "nuthatch-pm-"));
  const out = path.join(cwd, "out");
  if (existingParquet) {
    fs.mkdirSync(out);
    fs.writeFileSync(path.join(out, existingParquet), parquet);
  }
  const cache = path.join(cwd, "cache");
  const r = await run(publishedPkg(null), { NUTHATCH_PM_HOST: url, NUTHATCH_NPM_CACHE: cache },
    ["pm", "export", market, "--out", out]);
  return { ...r, hits, out, cache };
}

test("pm export uses the flat host layout and prints the footer row count without a binary", async (t) => {
  const r = await runExport(t, {
    "/pm/demo-market.parquet": { bytes: parquet },
    "/pm/demo-market.sha256": { bytes: checksum(parquet) },
    "/pm/demo-market.json": { bytes: JSON.stringify({ table: "fills", rows: 999 }) },
  });
  assert.equal(r.code, 0, r.stderr);
  assert.deepEqual(r.hits, ["/pm/demo-market.sha256", "/pm/demo-market.parquet", "/pm/demo-market.json"]);
  assert.deepEqual(fs.readFileSync(path.join(r.out, parquetName)), parquet);
  assert.match(r.stdout, /SHA-256 verified/);
  assert.match(r.stdout, /Rows: 4\b/);
  assert.match(r.stdout, /1\. SELECT count\(\*\) FROM read_parquet/);
  assert.match(r.stdout, /table fills/);
  assert.match(r.stdout, /Sample queries \(DuckDB \/ Python; `nuthatch sql` does not accept read_parquet\):/);
  assert.doesNotMatch(r.stdout, /DuckDB, or `nuthatch sql`/);
  assert.match(r.stdout, /Feedback:/);
  assert.equal(fs.existsSync(r.cache), false, "no binary was downloaded");
});

test("pm export defaults to the endpoint documented in npm/README.md", () => {
  const { DEFAULT_HOST } = require("../bin/pm-export.js");
  assert.equal(DEFAULT_HOST, "https://subgraphs.nuthatch-indexer.com/pm");
});

test("pm export sample queries name only the exported file in a reused output directory", async (t) => {
  const r = await runExport(t, { "/pm/demo-market.parquet": { bytes: parquet } }, "other-market.parquet");
  assert.equal(r.code, 0, r.stderr);
  const source = `read_parquet('${path.join(r.out, parquetName)}')`;
  const queries = r.stdout.split("\n").filter((line) => /^\s*\d+\. /.test(line));
  assert.deepEqual(queries, [
    `  1. SELECT count(*) FROM ${source};`,
    `  2. SELECT * FROM ${source} LIMIT 10;`,
    `  3. DESCRIBE SELECT * FROM ${source};`,
  ]);
});

for (const [label, flag, tail] of [
  ["--host last", "--host", []],
  ["--host before a flag", "--host", ["--out", "x"]],
  ["--out last", "--out", []],
  ["--out before a flag", "--out", ["--host", "http://127.0.0.1:1"]],
]) {
  test(`pm export rejects a valueless flag (${label})`, async () => {
    const r = await run(publishedPkg(null), { NUTHATCH_PM_HOST: "http://127.0.0.1:1" },
      ["pm", "export", market, flag, ...tail]);
    assert.notEqual(r.code, 0);
    assert.match(r.stderr, new RegExp(`${flag} needs a value`));
  });
}

test("pm export reports when the checksum sidecar is absent", async (t) => {
  const r = await runExport(t, { "/pm/demo-market.parquet": { bytes: parquet } });
  assert.equal(r.code, 0, r.stderr);
  assert.match(r.stdout, /SHA-256 unverified \(sidecar absent\)/);
  assert.match(r.stdout, /Rows: 4\b/);
});

for (const [label, files, error] of [
  ["a mismatched checksum", {
    "/pm/demo-market.parquet": { bytes: parquet },
    "/pm/demo-market.sha256": { bytes: checksum(Buffer.from("other")) },
  }, /refusing to keep it/],
  ["an invalid footer", {
    "/pm/demo-market.parquet": { bytes: Buffer.concat([parquet.subarray(0, -4), Buffer.from([0xd0, 0x41, 0x52, 0x31])]) },
  }, /invalid Parquet magic/],
  ["missing Content-Length", {
    "/pm/demo-market.parquet": { bytes: parquet, headers: {} },
  }, /missing or invalid Content-Length/],
]) {
  test(`pm export rejects ${label} and discards the temporary download`, async (t) => {
    const r = await runExport(t, files);
    assert.equal(r.code, 1);
    assert.match(r.stderr, error);
    assert.deepEqual(fs.readdirSync(r.out), []);
  });
}

test("pm export refuses unsafe slugs", async () => {
  const bad = await run(publishedPkg(null), {}, ["pm", "export", "../etc"]);
  assert.equal(bad.code, 1);
  assert.match(bad.stderr, /not a market slug/);
});

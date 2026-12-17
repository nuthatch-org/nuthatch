"use strict";

// Explicit, binary-free download from the prediction-market export host.
const crypto = require("node:crypto");
const fs = require("node:fs");
const path = require("node:path");
const { Readable } = require("node:stream");
const { pipeline } = require("node:stream/promises");

const DEFAULT_HOST = "https://subgraphs.nuthatch-indexer.com/pm";
const EXPORT_PATHS = (slug) => ({
  parquet: `${slug}.parquet`,
  checksum: `${slug}.sha256`,
  manifest: `${slug}.json`,
});
const FEEDBACK = "Feedback: what was missing or wrong? https://github.com/nuthatch-org/nuthatch/issues/new";
const SLUG = /^[a-z0-9][a-z0-9-]{0,199}$/;
const MAX_FOOTER_BYTES = 64 * 1024 * 1024;

class ExportError extends Error {}
class ChecksumMismatch extends ExportError {}

async function fetchFile(url, { optional = false, reload = false } = {}) {
  const res = await fetch(url, {
    cache: reload ? "reload" : "default",
    headers: { "Accept-Encoding": "identity" },
  });
  if (optional && res.status === 404) {
    await res.body?.cancel();
    return null;
  }
  if (res.status !== 200 || !res.body) {
    await res.body?.cancel();
    throw new ExportError(`could not fetch ${url}: HTTP ${res.status}`);
  }
  return res;
}

async function expectedChecksum(url, filename, reload) {
  const res = await fetchFile(url, { optional: true, reload });
  if (!res) return null;
  const match = /^([a-f0-9]{64}) [ *](.+)$/i.exec((await res.text()).trim());
  if (!match || match[2] !== filename) throw new ExportError(`invalid SHA-256 sidecar at ${url}`);
  return match[1].toLowerCase();
}

// Parquet FileMetaData uses Thrift Compact Protocol. Read num_rows and
// walk the remaining encoded fields to check the footer structure.
function metadataRows(metadata) {
  let offset = 0;
  const invalid = () => new ExportError("invalid Parquet footer metadata");
  function take(length) {
    if (length > metadata.length - offset) throw invalid();
    const start = offset;
    offset += length;
    return start;
  }
  const byte = () => metadata[take(1)];
  function varint() {
    let value = 0n;
    for (let shift = 0n; shift < 64n; shift += 7n) {
      const next = byte();
      if (shift === 63n && next > 1) throw invalid();
      value |= BigInt(next & 127) << shift;
      if (next < 128) return value;
    }
    throw invalid();
  }
  function size() {
    const value = varint();
    if (value > BigInt(metadata.length)) throw invalid();
    return Number(value);
  }
  function field(previous) {
    const header = byte();
    if (header === 0) return { type: 0 };
    if (!(header & 15)) throw invalid();
    const delta = header >> 4;
    const encodedId = delta ? 0n : varint();
    const id = delta ? previous + delta : Number((encodedId >> 1n) ^ -(encodedId & 1n));
    return { type: header & 15, id };
  }
  function skip(type, depth = 0, collection = false) {
    if (depth > 64) throw invalid();
    switch (type) {
      case 1:
      case 2:
        if (collection && ![1, 2].includes(byte())) throw invalid();
        return;
      case 3: take(1); return; // byte
      case 4:
      case 5:
      case 6: varint(); return; // i16, i32, i64
      case 7: take(8); return; // double
      case 8: take(size()); return; // binary
      case 9:
      case 10: { // list, set
        const header = byte();
        const length = (header >> 4) === 15 ? size() : header >> 4;
        for (let i = 0; i < length; i++) skip(header & 15, depth + 1, true);
        return;
      }
      case 11: { // map
        const length = size();
        if (!length) return;
        const types = byte();
        for (let i = 0; i < length; i++) {
          skip(types >> 4, depth + 1, true);
          skip(types & 15, depth + 1, true);
        }
        return;
      }
      case 12: { // struct
        let child = field(0);
        while (child.type) {
          skip(child.type, depth + 1);
          child = field(child.id);
        }
        return;
      }
      default: throw invalid();
    }
  }

  let rows;
  let previous = 0;
  const required = new Map([[1, 5], [2, 9], [3, 6], [4, 9]]);
  for (let entry = field(previous); entry.type; entry = field(previous)) {
    const { id, type } = entry;
    previous = id;
    if (required.has(id)) {
      if (type !== required.get(id)) throw invalid();
      required.delete(id);
    }
    if (id === 3) {
      const encodedRows = varint();
      if (encodedRows & 1n || rows !== undefined) throw invalid();
      rows = encodedRows >> 1n;
    } else {
      skip(type);
    }
  }
  if (required.size || offset !== metadata.length) throw invalid();
  return rows;
}

function parquetRows(filename, bytes) {
  if (bytes < 13) throw new ExportError("invalid Parquet footer length");
  const fd = fs.openSync(filename, "r");
  try {
    function read(length, position) {
      const buffer = Buffer.alloc(length);
      if (fs.readSync(fd, buffer, 0, length, position) !== length) {
        throw new ExportError("could not read Parquet footer");
      }
      return buffer;
    }
    const footer = read(8, bytes - 8);
    if (read(4, 0).toString() !== "PAR1" || footer.toString("latin1", 4) !== "PAR1") {
      throw new ExportError("invalid Parquet magic bytes");
    }
    const length = footer.readUInt32LE(0);
    if (!length || length > bytes - 12 || length > MAX_FOOTER_BYTES) {
      throw new ExportError("invalid or oversized Parquet footer length");
    }
    return metadataRows(read(length, bytes - 8 - length));
  } finally {
    fs.closeSync(fd);
  }
}

async function download(url, tmp, expected, reload) {
  const res = await fetchFile(url, { reload });
  const length = res.headers.get("content-length");
  if (!length || !/^\d+$/.test(length) || !Number.isSafeInteger(Number(length))) {
    await res.body.cancel();
    throw new ExportError("missing or invalid Content-Length for Parquet download");
  }

  const hash = expected && crypto.createHash("sha256");
  let bytes = 0;
  const body = Readable.fromWeb(res.body);
  body.on("data", (chunk) => {
    hash?.update(chunk);
    bytes += chunk.length;
  });
  await pipeline(body, fs.createWriteStream(tmp));
  if (bytes !== Number(length)) throw new ExportError("Parquet download does not match Content-Length");
  if (hash && hash.digest("hex") !== expected) {
    throw new ChecksumMismatch("Parquet download differs from the SHA-256 sidecar; refusing to keep it");
  }
  return { bytes, rows: parquetRows(tmp, bytes) };
}

async function exportMarket(slug, opts) {
  if (!SLUG.test(slug)) throw new ExportError(`"${slug}" is not a market slug (lowercase letters, digits and hyphens)`);
  const host = (opts.host || DEFAULT_HOST).replace(/\/+$/, "");
  const files = EXPORT_PATHS(slug);
  const outDir = path.resolve(opts.out || path.join("nuthatch-pm", slug));
  fs.mkdirSync(outDir, { recursive: true });

  const tmpDir = fs.mkdtempSync(path.join(outDir, ".partial-"));
  const tmp = path.join(tmpDir, files.parquet);
  try {
    const checksumUrl = `${host}/${files.checksum}`;
    const parquetUrl = `${host}/${files.parquet}`;
    let expected = await expectedChecksum(checksumUrl, files.parquet, false);
    let result;
    try {
      result = await download(parquetUrl, tmp, expected, false);
    } catch (e) {
      if (!(e instanceof ChecksumMismatch)) throw e;
      // A re-cut may briefly serve an old sidecar alongside the new Parquet.
      expected = await expectedChecksum(checksumUrl, files.parquet, true);
      if (!expected) throw e;
      result = await download(parquetUrl, tmp, expected, true);
    }
    const manifest = await fetchFile(`${host}/${files.manifest}`, { optional: true });
    const table = manifest ? (await manifest.json())?.table : undefined;
    const filename = path.join(outDir, files.parquet);
    fs.renameSync(tmp, filename);
    return { ...result, filename, checksumVerified: Boolean(expected), table };
  } catch (e) {
    if (e instanceof ExportError) throw e;
    throw new ExportError(`could not export ${slug}: ${e.cause?.message || e.message}`);
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
}

function sampleQueries(filename, table) {
  const src = `read_parquet('${filename.replace(/'/g, "''")}')`;
  const label = typeof table === "string" && /^[a-zA-Z0-9_]+$/.test(table) ? ` (table ${table})` : "";
  return [
    `SELECT count(*) FROM ${src};`,
    `SELECT * FROM ${src} LIMIT 10;`,
    `DESCRIBE SELECT * FROM ${src};`,
  ].map((q, i) => `  ${i + 1}. ${q}`).concat(label ? [`  ${label.trim()}`] : []);
}

async function main(args, env) {
  const rest = args.slice();
  let host = env.NUTHATCH_PM_HOST;
  let out;
  const positional = [];
  while (rest.length) {
    const a = rest.shift();
    if (a === "--host" || a === "--out") {
      const v = rest.shift();
      if (!v || v.startsWith("--")) throw new ExportError(`${a} needs a value`);
      if (a === "--host") host = v;
      else out = v;
    }
    else positional.push(a);
  }
  if (positional.length !== 1) throw new ExportError("usage: nuthatch-indexer pm export <slug> [--out DIR] [--host URL]");
  const started = Date.now();
  const r = await exportMarket(positional[0], { host, out });
  const secs = ((Date.now() - started) / 1000).toFixed(1);
  const checksum = r.checksumVerified ? "SHA-256 verified" : "SHA-256 unverified (sidecar absent)";
  const lines = [
    `Exported ${r.filename} (${r.bytes} bytes) in ${secs}s`,
    `Verified Content-Length and Parquet footer. ${checksum}.`,
    `Rows: ${r.rows}`,
    "Sample queries (DuckDB / Python; `nuthatch sql` does not accept read_parquet):",
    ...sampleQueries(r.filename, r.table),
    FEEDBACK,
  ];
  process.stdout.write(lines.join("\n") + "\n");
}

function run(args) {
  main(args, process.env).catch((e) => {
    if (!(e instanceof ExportError)) throw e;
    process.stderr.write(`nuthatch (npm): pm export: ${e.message}\n`);
    process.exit(1);
  });
}

module.exports = { run, exportMarket, DEFAULT_HOST };

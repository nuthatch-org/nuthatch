#!/usr/bin/env node
// Write a starter subgraph for the events the last `query.sh prepare` indexed.
//   node subgraph.mjs <slug> [outdir=./subgraph-<slug>] [Event1,Event2,...]
// Reads the prepared nest ($NUTHATCH_SKILL_DIR, default ~/.nuthatch-skill): nuthatch.toml, schema.json, abis/, window_start.
// Zero dependencies. One immutable entity per event; id = txHash.concatI32(logIndex).
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

const die = (m) => { console.error(`subgraph.mjs: ${m}`); process.exit(1); };
const [slug, outArg, evArg] = process.argv.slice(2);
if (!slug || !/^[a-z0-9][a-z0-9-]*$/.test(slug)) die('usage: subgraph.mjs <slug (a-z0-9-)> [outdir] [Event1,Event2]');
const base = process.env.NUTHATCH_SKILL_DIR || path.join(os.homedir(), '.nuthatch-skill');
const nest = path.join(base, 'nest');
if (!fs.existsSync(path.join(nest, 'nuthatch.toml'))) die('no prepared nest: run query.sh prepare first');

// --- nest config (tiny TOML reads; the file is machine-written by nuthatch init) ---
const toml = fs.readFileSync(path.join(nest, 'nuthatch.toml'), 'utf8');
const get = (k) => (toml.match(new RegExp(`^${k}\\s*=\\s*"?([^"\\n]+?)"?\\s*$`, 'm')) || [])[1];
const chain = get('chain');
const alias = get('alias');
const address = get('address');
const abiRel = get('abi');
const evNames = (evArg ? evArg.split(',') : ((toml.match(/^events\s*=\s*\[(.*)\]/m) || [])[1] || '').split(',').map((x) => x.replace(/["\s]/g, '')).filter(Boolean));
if (!chain || !alias || !address || !abiRel || !evNames.length) die('could not read chain/alias/address/abi/events from nuthatch.toml');
const wsFile = path.join(base, 'window_start');
const startBlock = fs.existsSync(wsFile) ? Number(fs.readFileSync(wsFile, 'utf8').trim()) : Number(get('start_block') || 0);
const network = chain; // nuthatch chain names (mainnet, arbitrum-one, ...) match The Graph's network names

const contract = alias.split(/[_-]/).map((w) => w[0].toUpperCase() + w.slice(1)).join('');
const abi = JSON.parse(fs.readFileSync(path.join(nest, abiRel), 'utf8'));
const schema = JSON.parse(fs.readFileSync(path.join(nest, 'schema.json'), 'utf8'));

// --- event signatures, exact (with `indexed`) ---
const canon = (t) => (t.type.startsWith('tuple') ? `(${t.components.map(canon).join(',')})${t.type.slice(5)}` : t.type);
const sigOf = (e) => `${e.name}(${e.inputs.map(canon).join(',')})`;
const graphType = (t, indexed) => {
  if (t.type.startsWith('tuple')) die(`tuple parameter '${t.name}' is not supported by this generator`);
  const arr = /\[\d*\]$/.test(t.type);
  const el = t.type.replace(/(\[\d*\])+$/, '');
  if (indexed && (arr || el === 'string' || el === 'bytes')) return { gql: 'Bytes', as: 'Bytes', cast: false }; // indexed dynamic types arrive as their hash
  let m;
  let one;
  if (el === 'address') one = { gql: 'Bytes', as: 'Bytes' };
  else if (el === 'bool') one = { gql: 'Boolean', as: 'boolean' };
  else if (el === 'string') one = { gql: 'String', as: 'string' };
  else if (/^bytes\d*$/.test(el)) one = { gql: 'Bytes', as: 'Bytes' };
  else if ((m = el.match(/^(u?)int(\d*)$/))) {
    const bits = Number(m[2] || 256);
    const small = m[1] ? bits <= 24 : bits <= 32;   // graph-ts hands these over as i32
    one = small ? { gql: 'Int', as: 'i32' } : { gql: 'BigInt', as: 'BigInt' };
  } else die(`unsupported parameter type ${t.type}`);
  return arr ? { gql: `[${one.gql}!]`, as: `Array<${one.as}>`, cast: el === 'address' } : { ...one, cast: false };
};

const RESERVED = new Set(['id', 'blockNumber', 'timestamp', 'txHash', 'logIndex']);
const events = evNames.map((name) => {
  const want = (schema.tables || []).find((t) => t.event.startsWith(`${name}(`));
  const cands = abi.filter((e) => e.type === 'event' && e.name === name);
  const e = (want && cands.find((c) => sigOf(c) === want.event)) || cands[0];
  if (!e) die(`event ${name} is not in the ABI`);
  const params = e.inputs.map((p, i) => {
    let field = p.name || `param${i}`;
    if (RESERVED.has(field)) field = `param_${field}`;
    return { field, accessor: p.name || `param${i}`, raw: p, ...graphType(p, p.indexed) };
  });
  const sig = `${e.name}(${e.inputs.map((p) => (p.indexed ? 'indexed ' : '') + canon(p)).join(',')})`;
  return { name: e.name, abiEntry: e, params, sig };
});

// --- write ---
const out = path.resolve(outArg || `subgraph-${slug}`);
fs.mkdirSync(path.join(out, 'abis'), { recursive: true });
fs.mkdirSync(path.join(out, 'src'), { recursive: true });
const w = (f, s) => fs.writeFileSync(path.join(out, f), s);

w('schema.graphql', events.map((e) => `type ${e.name} @entity(immutable: true) {
  id: Bytes!
${e.params.map((p) => `  ${p.field}: ${p.gql}!`).join('\n')}
  blockNumber: BigInt!
  timestamp: BigInt!
  txHash: Bytes!
}
`).join('\n'));

w(`abis/${contract}.json`, JSON.stringify(events.map((e) => e.abiEntry), null, 2) + '\n');

w('subgraph.yaml', `specVersion: 1.2.0
schema:
  file: ./schema.graphql
dataSources:
  - kind: ethereum
    name: ${contract}
    network: ${network}
    source:
      address: "${address}"
      abi: ${contract}
      startBlock: ${startBlock}
    mapping:
      kind: ethereum/events
      apiVersion: 0.0.9
      language: wasm/assemblyscript
      entities:
${events.map((e) => `        - ${e.name}`).join('\n')}
      abis:
        - name: ${contract}
          file: ./abis/${contract}.json
      eventHandlers:
${events.map((e) => `        - event: ${e.sig}
          handler: handle${e.name}`).join('\n')}
      file: ./src/mapping.ts
`);

w('src/mapping.ts', `import {
${events.map((e) => `  ${e.name} as ${e.name}Event,`).join('\n')}
} from "../generated/${contract}/${contract}"
import {
${events.map((e) => `  ${e.name},`).join('\n')}
} from "../generated/schema"
${events.map((e) => `
export function handle${e.name}(event: ${e.name}Event): void {
  let entity = new ${e.name}(event.transaction.hash.concatI32(event.logIndex.toI32()))
${e.params.map((p) => `  entity.${p.field} = ${p.cast ? `changetype<Array<Bytes>>(event.params.${p.accessor})` : `event.params.${p.accessor}`}`).join('\n')}
  entity.blockNumber = event.block.number
  entity.timestamp = event.block.timestamp
  entity.txHash = event.transaction.hash
  entity.save()
}
`).join('')}`);

w('.gitignore', 'node_modules\nbuild\ngenerated\n');
w('package.json', JSON.stringify({
  name: `subgraph-${slug}`,
  version: '0.1.0',
  private: true,
  scripts: { codegen: 'graph codegen', build: 'graph build' },
  dependencies: { '@graphprotocol/graph-cli': '0.98.1', '@graphprotocol/graph-ts': '0.38.2' },
}, null, 2) + '\n');

console.log(`wrote ${out}  (network ${network}, ${contract} ${address}, startBlock ${startBlock}, events ${events.map((e) => e.name).join(', ')})`);
console.log(`next: cd ${out} && npm install && npx graph codegen && npx graph build`);

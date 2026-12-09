#!/usr/bin/env node
// Write a starter subgraph for events you just queried with nuthatch. No dependencies (node >= 18).
//   node subgraph.mjs slug=grt-transfers network=arbitrum-one address=0x... start-block=123 \
//        [contract=GRT] [out=DIR] "Transfer(address indexed from,address indexed to,uint256 value)" ["Event2(...)" ...]
// One immutable entity per event. Params: elementary types only (address, bool, string, bytes, bytesN, intN, uintN).
const fail = (m) => { console.error("subgraph.mjs: " + m); process.exit(1); };
const a = process.argv.slice(2), o = {}, sigs = [];
for (let i = 0; i < a.length; i++) {
  const m = /^(slug|network|address|start-block|contract|out)=(.*)$/s.exec(a[i]);
  if (m) o[m[1]] = m[2]; else sigs.push(a[i]);
}
for (const k of ["slug", "network", "address", "start-block"]) if (!o[k]) fail(`${k}=... is required`);
if (!/^[a-z0-9][a-z0-9-]*$/.test(o.slug)) fail("slug=: lowercase letters, digits and dashes");
if (!/^[a-z0-9][a-z0-9-]*$/.test(o.network)) fail("network=: The Graph's name, e.g. mainnet, arbitrum-one, base, optimism");
if (!/^0x[0-9a-fA-F]{40}$/.test(o.address)) fail("address= must be a 0x address");
if (!/^\d+$/.test(o["start-block"])) fail("start-block= must be a block number");
if (!sigs.length) fail("give at least one event signature");
const contract = o.contract || "Contract";
if (!/^[A-Za-z][A-Za-z0-9]*$/.test(contract)) fail("contract=: letters and digits only");
const out = o.out || `subgraph-${o.slug}`;
const RESERVED = new Set(["id", "blockNumber", "timestamp", "txHash"]);

const events = sigs.map((s) => {
  const m = /^\s*(?:event\s+)?([A-Za-z_]\w*)\s*\((.*)\)\s*$/.exec(s);
  if (!m) fail(`cannot parse "${s}"`);
  const params = m[2].trim() === "" ? [] : m[2].split(",").map((p, i) => {
    const t = p.trim().split(/\s+/);
    const type = t.shift(), indexed = t[0] === "indexed";
    if (indexed) t.shift();
    if (!/^(address|bool|string|bytes\d{0,2}|u?int\d{0,3})$/.test(type)) fail(`"${s}": param type "${type}" is not supported (elementary types only)`);
    const name = t[0] || `param${i}`;
    if (!/^[A-Za-z_]\w*$/.test(name)) fail(`"${s}": bad param name "${name}"`);
    const bits = /^u?int(\d*)$/.exec(type);
    let gql, ts = false;
    if (type === "address" || type.startsWith("bytes")) gql = "Bytes";
    else if (type === "bool") gql = "Boolean";
    else if (type === "string") gql = "String";
    else { const n = +(bits[1] || 256); gql = n <= 24 ? "Int" : "BigInt"; }   // graph-ts: <=24 bits is i32
    return { type, indexed, name, field: RESERVED.has(name) ? name + "_" : name, gql, ts };
  });
  return { name: m[1], params, sig: `${m[1]}(${params.map((p) => (p.indexed ? "indexed " : "") + p.type).join(",")})`,
           abi: { type: "event", name: m[1], anonymous: false, inputs: params.map((p) => ({ indexed: p.indexed, name: p.name, type: p.type })) } };
});
if (new Set(events.map((e) => e.name)).size !== events.length) fail("two events share a name; list one signature per event name");
for (const e of events) if (e.name === contract) fail(`contract= "${contract}" collides with event ${e.name}; pick another`);

const fs = await import("node:fs"), path = await import("node:path");
if (fs.existsSync(out)) fail(`${out} already exists; remove it or pass out=`);
const w = (f, s) => { const p = path.join(out, f); fs.mkdirSync(path.dirname(p), { recursive: true }); fs.writeFileSync(p, s); };

w("schema.graphql", events.map((e) => `type ${e.name} @entity(immutable: true) {\n  id: Bytes!\n` +
  e.params.map((p) => `  ${p.field}: ${p.gql}!\n`).join("") +
  `  blockNumber: BigInt!\n  timestamp: BigInt!\n  txHash: Bytes!\n}\n`).join("\n"));

w("subgraph.yaml", `specVersion: 1.0.0
schema:
  file: ./schema.graphql
dataSources:
  - kind: ethereum
    name: ${contract}
    network: ${o.network}
    source:
      address: "${o.address}"
      abi: ${contract}
      startBlock: ${o["start-block"]}
    mapping:
      kind: ethereum/events
      apiVersion: 0.0.7
      language: wasm/assemblyscript
      entities:
${events.map((e) => `        - ${e.name}\n`).join("")}      abis:
        - name: ${contract}
          file: ./abis/${contract}.json
      eventHandlers:
${events.map((e) => `        - event: ${e.sig}\n          handler: handle${e.name}\n`).join("")}      file: ./src/mapping.ts
`);

w(`abis/${contract}.json`, JSON.stringify(events.map((e) => e.abi), null, 2) + "\n");

w("src/mapping.ts", `import {
${events.map((e) => `  ${e.name} as ${e.name}Event,\n`).join("")}} from "../generated/${contract}/${contract}"
import { ${events.map((e) => e.name).join(", ")} } from "../generated/schema"
${events.map((e) => `
export function handle${e.name}(event: ${e.name}Event): void {
  let entity = new ${e.name}(event.transaction.hash.concatI32(event.logIndex.toI32()))
${e.params.map((p) => `  entity.${p.field} = event.params.${p.name}\n`).join("")}  entity.blockNumber = event.block.number
  entity.timestamp = event.block.timestamp
  entity.txHash = event.transaction.hash
  entity.save()
}
`).join("")}`);

w("package.json", JSON.stringify({
  name: `subgraph-${o.slug}`, version: "0.1.0", license: "MIT", private: true,
  scripts: { codegen: "graph codegen", build: "graph build" },
  dependencies: { "@graphprotocol/graph-cli": "^0.98.0", "@graphprotocol/graph-ts": "^0.38.0" },
}, null, 2) + "\n");
console.log(`wrote ${out}/  (${events.length} event${events.length > 1 ? "s" : ""}); next: cd ${out} && npm install && npx graph codegen && npx graph build`);

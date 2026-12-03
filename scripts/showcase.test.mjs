// node --test scripts/showcase.test.mjs
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { test } from 'node:test';
import vm from 'node:vm';

// the page boots on load, so run it against a stand-in DOM and nest, then read what it wrote
async function boot(reply) {
  const seen = new Map();
  const node = () => new Proxy({}, { get: (t, k) => (k in t ? t[k] : (t[k] = k === 'dataset' ? {} : () => {})) });
  const $ = (s) => seen.get(s) ?? seen.set(s, node()).get(s);
  const context = vm.createContext({
    document: Object.assign(node(), { querySelector: $, documentElement: node() }),
    location: { search: '', href: 'https://x.test/showcase' }, localStorage: {},
    matchMedia: () => ({}), URL, URLSearchParams,
    fetch: async (url) => ({ ok: url.endsWith('/tables'), json: async () => reply }),
  });
  const script = await readFile(new URL('../showcase/app.js', import.meta.url), 'utf8');
  await vm.runInContext(script, context);
  return $;
}

for (const [name, reply] of [['empty', { tables: [] }], ['non-array', { tables: {} }], ['missing', {}]]) {
  test(`/tables reply (${name}) says there are no tables yet`, async () => {
    const $ = await boot(reply);
    assert.equal($('#title').textContent, 'No tables yet');
    assert.match($('#tagline').textContent, /no tables from \/tables/);
  });
}

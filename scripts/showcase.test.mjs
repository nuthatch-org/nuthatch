// node --test scripts/showcase.test.mjs
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { test } from 'node:test';
import vm from 'node:vm';

// the page boots on load, so run it against a stand-in DOM and nest, then read what it wrote
async function boot(reply, sql) {
  const seen = new Map();
  const node = (tag = '') => new Proxy({ tag, kids: [], replaceChildren(...k) { this.kids = k; }, append(...k) { this.kids.push(...k); this.lastChild = this.kids.at(-1); } },
    { get: (t, k) => (k in t ? t[k] : (t[k] = k === 'dataset' ? {} : () => {})) });
  const $ = (s) => seen.get(s) ?? seen.set(s, node()).get(s);
  const context = vm.createContext({
    document: Object.assign(node(), { querySelector: $, querySelectorAll: () => [], documentElement: node(), createElement: node, createElementNS: (_, tag) => Object.assign(node(tag), { setAttribute() {} }) }),
    location: { search: '', href: 'https://x.test/showcase' }, localStorage: {},
    matchMedia: () => ({}), URL, URLSearchParams, performance, setInterval: () => {},
    fetch: async (url) => {
      if (sql && url.includes('/sql?q=')) return { ok: true, json: async () => ({ rows: sql(new URL(url, 'https://x.test').searchParams.get('q')) }) };
      return { ok: url.endsWith('/tables'), json: async () => reply };
    },
  });
  const script = await readFile(new URL('../showcase/app.js', import.meta.url), 'utf8');
  await vm.runInContext(script, context);
  await new Promise(setImmediate); // the panels render after boot returns
  return $;
}

const nest = (...ints) => ({ tables: [{ table: 'transfer', columns: [{ name: 'from', sol_type: 'address' }, ...ints] }] });
const times = { name: 'block_timestamp', sol_type: 'implicit' };
const sender = (a, extra) => ({ a: '0x' + a.repeat(40), n: 3, ...extra });

// the text of every bar label and value in the top-senders chart
async function topSenders(columns, rows) {
  const $ = await boot(nest(...columns, times), (q) => (q.includes(' AS a, ') ? rows : []));
  const [chart] = $('#chart-top').kids;
  assert.equal(chart?.tag, 'svg', $('#chart-activity').kids[0]?.textContent);
  return chart.kids.filter((k) => k.tag === 'text').map((k) => k.textContent);
}

test('top senders are counted when a table has no amount column', async () => {
  const text = await topSenders([{ name: 'cliffTime', sol_type: 'uint40', storage: 'int64' }], [sender('a')]);
  assert.deepEqual(text, ['0xaaaaaa...aaaaaa', '3']);
});

test('a null sum draws as n/a beside the other senders', async () => {
  const text = await topSenders([{ name: 'value', sol_type: 'uint256', storage: 'word32' }], [sender('a', { v: null }), sender('b', { v: '7' })]);
  assert.deepEqual(text, ['0xaaaaaa...aaaaaa', 'n/a', '0xbbbbbb...bbbbbb', '7 ']);
});

for (const [name, reply] of [['empty', { tables: [] }], ['non-array', { tables: {} }], ['missing', {}]]) {
  test(`/tables reply (${name}) says there are no tables yet`, async () => {
    const $ = await boot(reply);
    assert.equal($('#title').textContent, 'No tables yet');
    assert.match($('#tagline').textContent, /no tables from \/tables/);
  });
}

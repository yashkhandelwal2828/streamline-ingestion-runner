const test = require('node:test');
const assert = require('node:assert/strict');

const { syncTitlePopularity, selectCatalogRows } = require('../dist/services/popularity/sync.js');

const memoryStore = (keys) => {
  const rows = new Map();
  const calls = { upserts: 0, prunes: [] };
  return {
    rows, calls,
    catalogKeys: async () => keys,
    upsert: async (batch, at) => { calls.upserts += 1; for (const r of batch) rows.set(`${r.mediaType}:${r.tmdbId}`, { ...r, at }); },
    prune: async (before) => { calls.prunes.push(before); return 0; },
  };
};

test('selectCatalogRows keeps only catalog ids with valid popularity', () => {
  const rows = selectCatalogRows('movie', [
    { id: 1, popularity: 50 }, { id: 2, popularity: 10 }, { id: 3, popularity: Number.NaN }, { id: 4, popularity: -1 },
  ], new Set([1, 3, 4]));
  assert.deepEqual(rows, [{ tmdbId: 1, mediaType: 'movie', popularity: 50 }]);
});

test('syncs movie and tv separately and never mixes ids across media types', async () => {
  const store = memoryStore([{ tmdbId: 10, mediaType: 'movie' }, { tmdbId: 10, mediaType: 'tv' }, { tmdbId: 11, mediaType: 'movie' }]);
  const exports = {
    movie: [{ id: 10, popularity: 99 }, { id: 11, popularity: 3 }, { id: 12, popularity: 500 }],
    tv: [{ id: 10, popularity: 7 }, { id: 11, popularity: 800 }],
  };
  const now = new Date('2026-12-10T09:30:00Z');
  const summary = await syncTitlePopularity({ store, fetchExport: async (t) => ({ dateKey: t, entries: exports[t] }), now: () => now }, { chunkSize: 100 });
  assert.equal(summary.written, 3);
  assert.equal(store.rows.get('movie:10').popularity, 99);
  assert.equal(store.rows.get('tv:10').popularity, 7);
  assert.equal(store.rows.has('tv:11'), false);
  assert.equal(store.rows.has('movie:12'), false);
  assert.deepEqual(store.calls.prunes, [new Date('2026-11-26T09:30:00Z')]);
});

test('an export failure skips pruning so a TMDB outage never empties the table', async () => {
  const store = memoryStore([{ tmdbId: 1, mediaType: 'movie' }]);
  const summary = await syncTitlePopularity({
    store,
    fetchExport: async (t) => { if (t === 'tv') throw new Error('404'); return { dateKey: t, entries: [{ id: 1, popularity: 5 }] }; },
  });
  assert.deepEqual(summary.failed, ['tv']);
  assert.equal(summary.written, 1);
  assert.equal(store.calls.prunes.length, 0);
});

test('dry run writes nothing', async () => {
  const store = memoryStore([{ tmdbId: 1, mediaType: 'movie' }]);
  await syncTitlePopularity({ store, fetchExport: async (t) => ({ dateKey: t, entries: [{ id: 1, popularity: 5 }] }) }, { dryRun: true });
  assert.equal(store.calls.upserts, 0);
  assert.equal(store.calls.prunes.length, 0);
});

const test = require('node:test');
const assert = require('node:assert/strict');
const { createPrismaIngestionStore } = require('../dist/services/ingestion/jobQueue');
const { enqueueOmdbBackfill } = require('../dist/services/ingestion/omdbEnqueue');

const now = new Date('2026-12-26T00:40:00Z');
const options = { now, logger: { info() {} } };
const movie = (id) => ({ id, tmdbId: id + 100, mediaType: id % 2 ? 'movie' : 'tv', imdbId: 'tt' + id });

function fixture(rows, regular = 0) {
  const active = new Set();
  const batches = [];
  const reads = [];
  const db = {
    movie: { findMany: async ({ take }) => rows.slice(0, take) },
    ingestionJob: {
      async findMany({ where }) {
        assert.deepEqual(where.status.in, ['QUEUED', 'RUNNING']);
        reads.push(where.dedupeKey.in.length);
        return where.dedupeKey.in.filter(key => active.has(key)).map(dedupeKey => ({ dedupeKey }));
      },
      async createMany({ data }) {
        batches.push(data);
        for (const job of data) active.add(job.dedupeKey);
        return { count: data.length };
      },
    },
  };
  const store = {
    ...createPrismaIngestionStore(db),
    countQueuedJobsByType: async () => 0,
    countMoviesCreatedSince: async () => 10000,
    getOmdbUsage: async () => ({ regular, retries: 0, total: regular }),
  };
  return { db, store, active, batches, reads };
}

test('one bulk lookup and insert for 900 candidates, with accurate replay counts', async (t) => {
  const previous = process.env.INGESTION_OMDB_DAILY_LIMIT;
  process.env.INGESTION_OMDB_DAILY_LIMIT = '950';
  t.after(() => {
    if (previous === undefined) delete process.env.INGESTION_OMDB_DAILY_LIMIT;
    else process.env.INGESTION_OMDB_DAILY_LIMIT = previous;
  });
  const rows = Array.from({ length: 1000 }, (_, i) => movie(i + 1));
  rows[4] = movie(1);
  rows[5].imdbId = '';
  const { db, store, active, batches, reads } = fixture(rows, 50);
  active.add('deep_enrich:tv:2');
  const first = await enqueueOmdbBackfill(db, store, options);
  assert.deepEqual([first.candidates, first.created, first.skipped, first.remainingBudget], [900, 897, 3, 3]);
  assert.deepEqual(reads, [899]);
  assert.equal(batches.length, 1);
  assert.equal(batches[0].length, 897);
  assert.deepEqual(batches[0].slice(0, 3).map(j => j.dedupeKey),
    ['deep_enrich:movie:1', 'deep_enrich:movie:3', 'deep_enrich:tv:4']);
  assert.ok(batches[0].every(j => j.source === 'omdb_enqueue' && j.priority === 220 && j.availableAt === now));
  const replay = await enqueueOmdbBackfill(db, store, options);
  assert.deepEqual([replay.created, replay.skipped, replay.remainingBudget], [0, 900, 900]);
  assert.equal(batches.length, 1);
});

test('batch failure propagates and retry honors the explicit cap', async () => {
  const { db, store, reads } = fixture([movie(1), movie(2)]);
  const insert = db.ingestionJob.createMany;
  db.ingestionJob.createMany = async () => { throw new Error('disconnected'); };
  const run = () => enqueueOmdbBackfill(db, store, { ...options, maxEnqueue: 1 });
  await assert.rejects(run(), /disconnected/);
  db.ingestionJob.createMany = insert;
  assert.equal((await run()).created, 1);
  assert.deepEqual(reads, [1, 1]);
});

test('empty and multi-chunk batches report inserted row counts', async () => {
  const { store, reads } = fixture([]);
  assert.equal(await store.enqueueJobs([]), 0);
  const rows = Array.from({ length: 1001 }, (_, i) => ({ dedupeKey: String(i) }));
  assert.equal(await store.enqueueJobs([...rows, rows[0]]), 1001);
  assert.deepEqual(reads, [1000, 2]);
});

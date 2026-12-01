const test = require('node:test');
const assert = require('node:assert/strict');
const { loadTsModule } = require('./helpers/load-ts');

const { createPrismaIngestionStore } = loadTsModule('src/services/ingestion/jobQueue.ts');
const { runNextIngestionJob } = loadTsModule('src/services/ingestion/pipeline.ts');

const now = new Date('2026-06-09T12:00:00.000Z');

const createQueue = (job = {}) => {
  const row = {
    id: 'job-1',
    status: 'QUEUED',
    type: 'FETCH',
    source: 'schedule',
    region: 'IN',
    priority: 100,
    attempts: 0,
    maxAttempts: 3,
    payload: { tmdbId: 123, mediaType: 'movie' },
    availableAt: now,
    claimToken: null,
    ...job,
  };
  const snapshots = [];
  const enqueued = [];
  const matches = (where) => Object.entries(where).every(([key, value]) => {
    if (key === 'OR') return value.some(matches);
    if (value && 'lte' in Object(value)) return row[key] != null && row[key] <= value.lte;
    return row[key] === value;
  });
  const update = ({ where, data }) => {
    if (!matches(where)) return [];
    for (const [key, value] of Object.entries(data)) {
      if (value !== undefined) {
        row[key] = value && 'increment' in Object(value) ? row[key] + value.increment : value;
      }
    }
    return [{ ...row }];
  };

  const database = {
    ingestionJob: {
      findFirst: async ({ where }) => matches(where) ? { ...row } : null,
      findMany: async ({ where }) => matches(where) ? [{ ...row }] : [],
      updateManyAndReturn: async (params) => update(params),
      updateMany: async (params) => ({ count: update(params).length }),
      async create({ data }) {
        enqueued.push(data);
        return data;
      },
    },
    ingestionSnapshot: {
      async create({ data }) {
        snapshots.push(data);
        return { ...data, id: 'snapshot-1' };
      },
    },
    $transaction: async (work) => work(database),
  };
  return { store: createPrismaIngestionStore(database), database, row, snapshots, enqueued };
};

test('a same-clock replay revokes every worker transition while current quota defer preserves attempts', async () => {
  const { store, row } = createQueue();
  const first = await store.claimNextJob(now);
  await store.replayJob(first.id, now);
  const second = await store.claimNextJob(now);

  assert.ok(first.claimToken);
  assert.equal(first.lockedAt.getTime(), second.lockedAt.getTime());
  assert.equal(first.attempts, second.attempts);
  assert.notEqual(first.claimToken, second.claimToken);
  const untouched = { ...row };
  assert.equal(await store.completeJob(first), false);
  assert.equal(await store.rescheduleJob(first, { errorMessage: 'stale retry', availableAt: now }), false);
  assert.equal(await store.deferJob(first, { reason: 'stale quota', availableAt: now }), false);
  assert.equal(await store.deadLetterJob(first, { errorMessage: 'stale failure' }), false);
  assert.deepEqual(row, untouched);

  assert.equal(await store.rescheduleJob(second, { errorMessage: 'retry', availableAt: now }), true);
  const third = await store.claimNextJob(now);
  assert.equal(third.attempts, 1);
  assert.equal(await store.deferJob(third, { reason: 'quota', availableAt: now }), true);
  const fourth = await store.claimNextJob(now);
  assert.equal(fourth.attempts, 1);
  assert.notEqual(fourth.claimToken, third.claimToken);
  assert.equal(await store.deadLetterJob(fourth, { errorMessage: 'current failure' }), true);
  assert.equal(row.status, 'DEAD_LETTERED');
  assert.equal(row.attempts, 2);
  assert.equal(row.claimToken, null);
});

test('stale recovery counts only updates to its observed claim and still recovers legacy claims', async () => {
  const { store, database, row } = createQueue();
  const first = await store.claimNextJob(now);
  const updateMany = database.ingestionJob.updateMany;
  database.ingestionJob.updateMany = async (params) => {
    database.ingestionJob.updateMany = updateMany;
    await store.replayJob(first.id, now);
    await store.claimNextJob(now);
    return updateMany(params);
  };

  const stale = { staleAfterMinutes: 0 };
  assert.equal(await store.recoverStaleRunningJobs(now, stale), 0);
  assert.equal(row.status, 'RUNNING');
  assert.equal(row.attempts, 0);

  database.ingestionJob.updateMany = async (params) => {
    database.ingestionJob.updateMany = updateMany;
    row.lastHeartbeatAt = new Date(now.getTime() + 1);
    return updateMany(params);
  };
  assert.equal(await store.recoverStaleRunningJobs(now, stale), 0);
  assert.equal(row.attempts, 0);

  row.claimToken = null;
  row.lastHeartbeatAt = null;
  assert.equal(await store.recoverStaleRunningJobs(now, stale), 1);
  assert.equal(row.status, 'QUEUED');
  assert.equal(row.attempts, 1);
});

test('replayed fetch result cannot publish a snapshot or normalization job', async () => {
  const { store, row, snapshots, enqueued } = createQueue();
  let start;
  let finish;
  const providerStarted = new Promise((resolve) => { start = resolve; });
  const providerResponse = new Promise((resolve) => { finish = resolve; });
  const worker = runNextIngestionJob(store, {
    now: () => new Date(now),
    getMovieDetails: async () => {
      start();
      return providerResponse;
    },
  });

  await providerStarted;
  await store.replayJob(row.id, now);
  const current = await store.claimNextJob(now);
  finish({ id: 123 });
  assert.deepEqual(await worker, { processed: false, claimLost: true, jobId: row.id, type: 'FETCH' });
  assert.equal(row.status, 'RUNNING');
  assert.equal(row.claimToken, current.claimToken);
  assert.deepEqual(snapshots, []);
  assert.deepEqual(enqueued, []);
  assert.equal(await store.completeJob(current), true);
});

test('failed provider call after replay does not report a retry or dead letter', async () => {
  for (const attempts of [0, 2]) {
    const { store, row } = createQueue({ attempts });
    let current;
    const outcome = await runNextIngestionJob(store, {
      now: () => new Date(now),
      getMovieDetails: async () => {
        await store.replayJob(row.id, now);
        current = await store.claimNextJob(now);
        throw new Error('TMDB timeout');
      },
    });

    assert.deepEqual(outcome, { processed: false, claimLost: true, jobId: row.id, type: 'FETCH' });
    assert.equal(row.status, 'RUNNING');
    assert.equal(row.claimToken, current.claimToken);
    assert.equal(row.attempts, 0);
  }
});

test('stale normalization cannot write the movie or delete its snapshot', async () => {
  const { store, database, row, enqueued } = createQueue({
    type: 'NORMALIZE',
    priority: 250,
    payload: { tmdbId: 123, mediaType: 'movie', snapshotId: 'snapshot-1' },
  });
  const effects = [];
  database.movie = {
    async upsert() {
      effects.push('movie');
      return { id: 1 };
    },
  };
  database.platformAvailability = {
    async deleteMany() { effects.push('availability'); },
  };
  database.ingestionSnapshot.findUnique = async () => {
    await store.replayJob(row.id, now);
    await store.claimNextJob(now);
    return {
      id: 'snapshot-1',
      payload: { id: 123, imdb_id: 'tt0123', title: 'Example', release_date: '2026-06-01' },
    };
  };
  database.ingestionSnapshot.deleteMany = async () => {
    effects.push('snapshot deletion');
    return { count: 1 };
  };

  const outcome = await runNextIngestionJob(store, { now: () => new Date(now) });
  assert.deepEqual(outcome, { processed: false, claimLost: true, jobId: row.id, type: 'NORMALIZE' });
  assert.equal(row.status, 'RUNNING');
  assert.deepEqual(effects, []);
  assert.deepEqual(enqueued, []);
});

test('stale OMDb quota check cannot defer a replacement claim', async () => {
  const { store, row } = createQueue({
    type: 'DEEP_ENRICH',
    payload: { tmdbId: 123, mediaType: 'movie', imdbId: 'tt0123' },
  });
  let current;
  let ratingsCalls = 0;
  const outcome = await runNextIngestionJob({
    ...store,
    async getOmdbUsage() {
      await store.replayJob(row.id, now);
      current = await store.claimNextJob(now);
      return { regular: Infinity, retries: Infinity, total: Infinity };
    },
  }, {
    now: () => new Date(now),
    getRatings: async () => {
      ratingsCalls += 1;
      return {};
    },
  });

  assert.deepEqual(outcome, { processed: false, claimLost: true, jobId: row.id, type: 'DEEP_ENRICH' });
  assert.equal(row.status, 'RUNNING');
  assert.equal(row.availableAt.getTime(), now.getTime());
  assert.equal(row.claimToken, current.claimToken);
  assert.equal(ratingsCalls, 0);
});

test('catalog completion deduplicates active and repeated follow-up jobs in bounded batches', async () => {
  const { store, database, row } = createQueue();
  const claim = await store.claimNextJob(now);
  const batches = [];
  const active = new Set(['job-0']);
  database.ingestionJob.findMany = async ({ where }) => where.dedupeKey.in
    .filter((key) => active.has(key))
    .map((dedupeKey) => ({ dedupeKey }));
  database.ingestionJob.createMany = async ({ data }) => {
    batches.push(data);
    for (const { dedupeKey } of data) active.add(dedupeKey);
    return { count: data.length };
  };

  const jobs = Array.from({ length: 1002 }, (_, index) => ({ dedupeKey: `job-${index}` }));
  jobs[2] = jobs[1];
  jobs[1000] = jobs[3];
  assert.equal(await store.completeJob(claim, {}, (writes) => writes.enqueueJobs(jobs)), true);
  assert.equal(row.status, 'COMPLETED');
  assert.deepEqual(batches.map((batch) => batch.length), [998, 1]);
  assert.deepEqual(batches[1], [{ dedupeKey: 'job-1001' }]);
});

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const ts = require('typescript');

const loadTsModule = (relativePath) => {
  const filename = path.join(__dirname, '..', relativePath);
  const source = fs.readFileSync(filename, 'utf8');
  const { outputText } = ts.transpileModule(source, {
    compilerOptions: {
      module: ts.ModuleKind.CommonJS,
      target: ts.ScriptTarget.ES2020,
      esModuleInterop: true,
    },
    fileName: filename,
  });

  const module = { exports: {} };
  const localRequire = (request) => {
    if (request.startsWith('.')) {
      const resolved = path.join(path.dirname(relativePath), request);
      return loadTsModule(path.extname(resolved) ? resolved : `${resolved}.ts`);
    }

    return require(request);
  };

  const factory = new Function('module', 'exports', 'require', outputText);
  factory(module, module.exports, localRequire);
  return module.exports;
};

const { createPrismaIngestionStore } = loadTsModule('src/services/ingestion/jobQueue.ts');
const {
  parseIngestionAllowedJobTypes,
  getIngestionDailyTarget,
} = loadTsModule('src/services/ingestion/queueConfig.ts');
const { shouldDeferOmdbEnqueue } = loadTsModule('src/services/ingestion/omdbEnqueue.ts');

test('ingestion writes request only IDs while preserving snapshot and movie data', async () => {
  const snapshot = { payload: { title: 'Example' } };
  const movie = { tmdbId: 42, mediaType: 'movie', title: 'Example' };
  const enrichment = { plotFull: 'A longer story.' };
  const writes = [];
  const record = (id) => async (args) => {
    writes.push(args);
    return { id };
  };
  const store = createPrismaIngestionStore({
    ingestionSnapshot: { create: record('snapshot-1') },
    movie: { upsert: record(7), update: record(7) },
  });

  assert.equal((await store.createSnapshot(snapshot)).id, 'snapshot-1');
  const saved = await store.upsertMovie(movie);
  assert.equal(saved.id, 7);
  await store.updateMovieById(saved.id, enrichment);
  await store.updateMovieByTmdbId(movie.tmdbId, movie.mediaType, enrichment);

  assert.deepEqual(writes.map((args) => args.data ?? args.create), [snapshot, movie, enrichment, enrichment]);
  for (const { select } of writes) assert.deepEqual(select, { id: true });
});

test('parseIngestionAllowedJobTypes filters unknown values', () => {
  assert.deepEqual(
    parseIngestionAllowedJobTypes({ INGESTION_ALLOWED_JOB_TYPES: 'FETCH,NORMALIZE,NOT_REAL' }),
    ['FETCH', 'NORMALIZE'],
  );
  assert.deepEqual(parseIngestionAllowedJobTypes({ INGESTION_ALLOWED_JOB_TYPES: '' }), []);
});

test('claimNextJob respects INGESTION_ALLOWED_JOB_TYPES filter', async () => {
  const calls = [];
  const prisma = {
    ingestionJob: {
      findFirst: async (args) => {
        calls.push(args);
        return { id: 'job-1', type: 'FETCH', status: 'QUEUED' };
      },
      updateManyAndReturn: async ({ data }) => [{ id: 'job-1', type: 'FETCH', ...data }],
    },
  };

  const store = createPrismaIngestionStore(prisma, { allowedJobTypes: ['FETCH', 'NORMALIZE'] });
  const claimed = await store.claimNextJob(new Date('2026-06-09T00:00:00.000Z'));

  assert.equal(claimed.id, 'job-1');
  assert.deepEqual(calls[0].where.type, { in: ['FETCH', 'NORMALIZE'] });
});

test('claimNextJob without filter does not constrain type', async () => {
  const calls = [];
  const prisma = {
    ingestionJob: {
      findFirst: async (args) => {
        calls.push(args);
        return null;
      },
      updateManyAndReturn: async () => [],
    },
  };

  const store = createPrismaIngestionStore(prisma);
  await store.claimNextJob();

  assert.equal(calls[0].where.type, undefined);
});

test('shouldDeferOmdbEnqueue waits when FETCH backlog is high', async () => {
  const result = await shouldDeferOmdbEnqueue(
    {
      countQueuedJobsByType: async (type) => (type === 'FETCH' ? 150 : 0),
      countMoviesCreatedSince: async () => 500,
    },
    { env: { INGESTION_OMDB_MAX_FETCH_BACKLOG: '100', INGESTION_DAILY_TARGET: '500' } },
  );

  assert.equal(result.deferred, true);
  assert.equal(result.skippedReason, 'fetch_backlog');
});

test('shouldDeferOmdbEnqueue waits when catalog is behind daily target', async () => {
  const result = await shouldDeferOmdbEnqueue(
    {
      countQueuedJobsByType: async () => 0,
      countMoviesCreatedSince: async () => 10,
    },
    {
      now: new Date('2026-06-09T12:00:00.000Z'),
      env: {
        INGESTION_DAILY_TARGET: '500',
        INGESTION_OMDB_MIN_CATALOG_PROGRESS_RATIO: '0.8',
      },
    },
  );

  assert.equal(result.deferred, true);
  assert.equal(result.skippedReason, 'catalog_behind_target');
  assert.equal(result.requiredToday, 400);
});

test('getIngestionDailyTarget defaults to 500', () => {
  assert.equal(getIngestionDailyTarget({}), 500);
});

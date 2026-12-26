import { randomUUID } from 'node:crypto';

type CatalogRefreshInput = {
  source: string;
  pagesToScan: number;
  dailyTarget: number;
  mode?: 'discover' | 'bootstrap_export';
  targetCatalogSize?: number;
  batchSize?: number;
  region?: string;
  requestedBy?: string | null;
  createdAt?: Date;
  shadowMode?: boolean;
};

type DeltaRefreshInput = {
  source: string;
  region?: string;
  windowHours?: number;
  pagesToScan?: number;
  targetCount?: number;
  priority?: number;
  shadowMode?: boolean;
  createdAt?: Date;
};

type FetchJobInput = {
  source: string;
  tmdbId: number;
  mediaType: 'movie' | 'tv';
  region?: string;
  requestedBy?: string | null;
  priority?: number;
  shadowMode?: boolean;
  createdAt?: Date;
};

type NormalizeJobInput = {
  source: string;
  tmdbId: number;
  mediaType: 'movie' | 'tv';
  snapshotId: string;
  region?: string;
  priority?: number;
  shadowMode?: boolean;
  createdAt?: Date;
};

type DeepEnrichJobInput = {
  source: string;
  movieId?: number | null;
  tmdbId?: number | null;
  mediaType: 'movie' | 'tv';
  imdbId?: string | null;
  region?: string;
  priority?: number;
  shadowMode?: boolean;
  createdAt?: Date;
};

type RawSnapshotInput = {
  source: string;
  externalId: string;
  region?: string;
  payload: unknown;
  jobId?: string | null;
  capturedAt?: Date;
  retentionDays?: number;
};

type PlatformAvailabilityInput = {
  movieId: number;
  details: Record<string, any>;
  requestedRegions?: string[];
  capturedAt?: Date;
};

export type IngestionClaim = {
  id: string;
  claimToken: string;
};

export type IngestionJobEffects = {
  enqueueJob: (job: Record<string, any>) => Promise<any>;
  enqueueJobs: (jobs: Record<string, any>[]) => Promise<number>;
  createSnapshot: (snapshot: Record<string, any>) => Promise<{ id: string }>;
  deleteSnapshotById?: (snapshotId: string) => Promise<number>;
  upsertMovie?: (movie: Record<string, any>) => Promise<{ id: number }>;
  replacePlatformAvailability?: (movieId: number, records: Array<Record<string, any>>) => Promise<any>;
  setInternalState?: (key: string, value: unknown, now?: Date) => Promise<any>;
  updateMovieById?: (movieId: number, data: Record<string, any>) => Promise<{ id: number }>;
  updateMovieByTmdbId?: (tmdbId: number, mediaType: 'movie' | 'tv', data: Record<string, any>) => Promise<{ id: number }>;
};

type IngestionJobRecord = {
  id: string;
  dedupeKey: string;
  status: string;
};

type IngestionStore = {
  findActiveJobByDedupeKey: (dedupeKey: string) => Promise<IngestionJobRecord | null>;
  createJob: (data: Record<string, any>) => Promise<IngestionJobRecord>;
};

const DEFAULT_REGION = 'IN';
const DEFAULT_RETENTION_DAYS = 1;
const ACTIVE_JOB_STATUSES = ['QUEUED', 'RUNNING'];
const RELEASE_CLAIM = { claimToken: null, lockedAt: null, lastHeartbeatAt: null };
const ENQUEUE_BATCH_SIZE = 1000;
const COMPLETION_TRANSACTION_TIMEOUT_MS = 30_000;

const getSnapshotRetentionDays = (env: Record<string, string | undefined> = process.env) => {
  const parsed = Number.parseInt(String(env.INGESTION_SNAPSHOT_RETENTION_DAYS ?? DEFAULT_RETENTION_DAYS), 10);
  if (!Number.isFinite(parsed) || parsed < 1) {
    return DEFAULT_RETENTION_DAYS;
  }

  return Math.min(parsed, 30);
};

export const normalizeRegion = (region?: string) => {
  return (region || DEFAULT_REGION).trim().toUpperCase();
};

export const buildCatalogRefreshDedupeKey = ({
  pagesToScan,
  dailyTarget,
  mode,
  region,
}: Pick<CatalogRefreshInput, 'pagesToScan' | 'dailyTarget' | 'mode' | 'region'>) => {
  const normalizedMode = mode ?? 'discover';
  const modeSuffix = normalizedMode === 'discover' ? '' : `:${normalizedMode}`;
  return `catalog_refresh:${normalizeRegion(region)}:${pagesToScan}:${dailyTarget}${modeSuffix}`;
};

export const buildCatalogRefreshJobData = (input: CatalogRefreshInput) => {
  const createdAt = input.createdAt ?? new Date();
  const region = normalizeRegion(input.region);
  const mode = input.mode ?? 'discover';

  return {
    type: 'CATALOG_REFRESH',
    status: 'QUEUED',
    source: input.source,
    region,
    requestedBy: input.requestedBy ?? null,
    shadowMode: input.shadowMode ?? false,
    dedupeKey: buildCatalogRefreshDedupeKey(input),
    priority: input.shadowMode ? 50 : 100,
    payload: {
      mode,
      pagesToScan: input.pagesToScan,
      dailyTarget: input.dailyTarget,
      targetCatalogSize: input.targetCatalogSize ?? 50_000,
      batchSize: input.batchSize ?? Math.max(1200, input.dailyTarget),
      region,
    },
    availableAt: createdAt,
    maxAttempts: 5,
  };
};

export const buildDeltaRefreshJobData = (input: DeltaRefreshInput) => {
  const createdAt = input.createdAt ?? new Date();
  const region = normalizeRegion(input.region);
  const windowHours = input.windowHours ?? 36;
  const pagesToScan = input.pagesToScan ?? 12;
  const targetCount = input.targetCount ?? 800;

  return {
    type: 'DISCOVER',
    status: 'QUEUED',
    source: input.source,
    region,
    requestedBy: null,
    shadowMode: input.shadowMode ?? false,
    dedupeKey: `delta_refresh:${region}:${windowHours}:${pagesToScan}:${targetCount}`,
    priority: input.priority ?? 240,
    payload: {
      mode: 'delta_refresh',
      region,
      windowHours,
      pagesToScan,
      targetCount,
    },
    availableAt: createdAt,
    maxAttempts: 5,
  };
};

export const buildFetchJobData = (input: FetchJobInput) => {
  const createdAt = input.createdAt ?? new Date();
  const region = normalizeRegion(input.region);

  return {
    type: 'FETCH',
    status: 'QUEUED',
    source: input.source,
    region,
    requestedBy: input.requestedBy ?? null,
    shadowMode: input.shadowMode ?? false,
    dedupeKey: `fetch:${input.mediaType}:${input.tmdbId}:${region}`,
    priority: input.priority ?? 100,
    payload: {
      tmdbId: input.tmdbId,
      mediaType: input.mediaType,
    },
    availableAt: createdAt,
    maxAttempts: 5,
  };
};

export const buildNormalizeJobData = (input: NormalizeJobInput) => {
  const createdAt = input.createdAt ?? new Date();
  const region = normalizeRegion(input.region);

  return {
    type: 'NORMALIZE',
    status: 'QUEUED',
    source: input.source,
    region,
    requestedBy: null,
    shadowMode: input.shadowMode ?? false,
    dedupeKey: `normalize:${input.mediaType}:${input.tmdbId}:${input.snapshotId}`,
    priority: input.priority ?? 100,
    payload: {
      tmdbId: input.tmdbId,
      mediaType: input.mediaType,
      snapshotId: input.snapshotId,
    },
    availableAt: createdAt,
    maxAttempts: 5,
  };
};

export const buildDeepEnrichJobData = (input: DeepEnrichJobInput) => {
  const createdAt = input.createdAt ?? new Date();
  const region = normalizeRegion(input.region);
  const dedupeIdentity = input.movieId ?? `tmdb:${input.tmdbId ?? 'unknown'}`;

  return {
    type: 'DEEP_ENRICH',
    status: 'QUEUED',
    source: input.source,
    region,
    requestedBy: null,
    shadowMode: input.shadowMode ?? false,
    dedupeKey: `deep_enrich:${input.mediaType}:${dedupeIdentity}`,
    priority: input.priority ?? 200,
    payload: {
      movieId: input.movieId ?? null,
      tmdbId: input.tmdbId ?? null,
      mediaType: input.mediaType,
      imdbId: input.imdbId ?? null,
    },
    availableAt: createdAt,
    maxAttempts: 5,
  };
};

export const enqueueCatalogRefreshJob = async (
  store: IngestionStore,
  input: CatalogRefreshInput,
) => {
  const jobData = buildCatalogRefreshJobData(input);
  const existingJob = await store.findActiveJobByDedupeKey(jobData.dedupeKey);

  if (existingJob) {
    return {
      created: false,
      job: existingJob,
    };
  }

  const createdJob = await store.createJob(jobData);

  return {
    created: true,
    job: createdJob,
  };
};

export const enqueueDeltaRefreshJob = async (
  store: IngestionStore,
  input: DeltaRefreshInput,
) => {
  const jobData = buildDeltaRefreshJobData(input);
  const existingJob = await store.findActiveJobByDedupeKey(jobData.dedupeKey);

  if (existingJob) {
    return {
      created: false,
      job: existingJob,
    };
  }

  const createdJob = await store.createJob(jobData);
  return {
    created: true,
    job: createdJob,
  };
};

export const buildPlatformAvailabilityRecords = ({
  movieId,
  details,
  requestedRegions = [DEFAULT_REGION],
  capturedAt = new Date(),
}: PlatformAvailabilityInput) => {
  const providerResults = details?.['watch/providers']?.results ?? {};

  return requestedRegions.flatMap((requestedRegion) => {
    const region = normalizeRegion(requestedRegion);
    const regionResult = providerResults[region];
    const flatrateProviders = Array.isArray(regionResult?.flatrate) ? regionResult.flatrate : [];

    return flatrateProviders
      .filter((provider: { provider_name?: string }) => typeof provider.provider_name === 'string' && provider.provider_name.trim().length > 0)
      .map((provider: { provider_name: string }) => ({
        movieId,
        region,
        providerName: provider.provider_name.trim(),
        watchLink: regionResult?.link ?? null,
        lastSeenAt: capturedAt,
      }));
  });
};

export const buildRawSnapshotData = ({
  source,
  externalId,
  region,
  payload,
  jobId,
  capturedAt = new Date(),
  retentionDays = getSnapshotRetentionDays(),
}: RawSnapshotInput) => {
  const expiresAt = new Date(capturedAt);
  expiresAt.setUTCDate(expiresAt.getUTCDate() + retentionDays);

  return {
    source,
    externalId,
    region: normalizeRegion(region),
    payload,
    jobId: jobId ?? null,
    createdAt: capturedAt,
    expiresAt,
  };
};

type IngestionStoreOptions = {
  allowedJobTypes?: readonly string[];
};

type IngestionDatabase = {
  ingestionJob: {
    findFirst: (args?: any) => Promise<IngestionJobRecord | null>;
    create: (args: any) => Promise<IngestionJobRecord>;
    createMany?: (args: any) => Promise<{ count: number }>;
    updateManyAndReturn?: (args: any) => Promise<any[]>;
    updateMany?: (args: any) => Promise<{ count: number }>;
    findMany?: (args: any) => Promise<any[]>;
    count?: (args: any) => Promise<number>;
  };
  ingestionSnapshot?: {
    create: (args: any) => Promise<any>;
    findUnique: (args: any) => Promise<any>;
    findFirst?: (args: any) => Promise<any>;
    findMany?: (args: any) => Promise<any[]>;
    deleteMany?: (args: any) => Promise<{ count: number }>;
  };
  movie?: {
    upsert: (args: any) => Promise<any>;
    findUnique: (args: any) => Promise<any>;
    findMany?: (args: any) => Promise<any[]>;
    count?: (args: any) => Promise<number>;
    update: (args: any) => Promise<any>;
  };
  platformAvailability?: {
    deleteMany: (args: any) => Promise<any>;
    createMany: (args: any) => Promise<any>;
  };
  $transaction?: (arg: any, options?: { timeout?: number }) => Promise<any>;
};

export const createPrismaIngestionStore = (
  prisma: IngestionDatabase,
  options: IngestionStoreOptions = {},
  transactionScoped = false,
) => {
  const allowedJobTypes = (options.allowedJobTypes ?? []).filter(Boolean);

  const findActiveJobByDedupeKey = async (dedupeKey: string) => {
    return prisma.ingestionJob.findFirst({
      where: {
        dedupeKey,
        status: {
          in: ACTIVE_JOB_STATUSES,
        },
      },
      orderBy: {
        createdAt: 'desc',
      },
    });
  };

  const createJob = async (data: Record<string, any>) => {
    return prisma.ingestionJob.create({
      data,
    });
  };

  const updateClaim = async (
    claim: IngestionClaim,
    data: Record<string, any>,
    database = prisma,
  ): Promise<boolean> => {
    if (!claim.claimToken) {
      return false;
    }
    if (!database.ingestionJob.updateMany) {
      throw new Error('Job transitions require Prisma ingestionJob.updateMany support');
    }

    const result = await database.ingestionJob.updateMany({
      where: { id: claim.id, status: 'RUNNING', claimToken: claim.claimToken },
      data: { ...data, ...RELEASE_CLAIM },
    });
    return result.count === 1;
  };

  return {
    findActiveJobByDedupeKey,
    createJob,
    async enqueueJob(data: Record<string, any>) {
      const existingJob = await findActiveJobByDedupeKey(data.dedupeKey);
      if (existingJob) {
        return existingJob;
      }

      return createJob(data);
    },
    async enqueueJobs(jobs: Record<string, any>[]) {
      if (jobs.length === 0) {
        return 0;
      }
      if (!prisma.ingestionJob.findMany || !prisma.ingestionJob.createMany) {
        throw new Error('enqueueJobs requires Prisma ingestionJob.findMany and createMany support');
      }

      let created = 0;
      // Keep each query below PostgreSQL's parameter limit for large catalog batches.
      for (let offset = 0; offset < jobs.length; offset += ENQUEUE_BATCH_SIZE) {
        const batch = jobs.slice(offset, offset + ENQUEUE_BATCH_SIZE);
        const active = await prisma.ingestionJob.findMany({
          where: {
            dedupeKey: { in: batch.map((job) => job.dedupeKey) },
            status: { in: ACTIVE_JOB_STATUSES },
          },
          select: { dedupeKey: true },
        });
        const seen = new Set(active.map((job) => job.dedupeKey));
        const newJobs = batch.filter((job) => {
          if (seen.has(job.dedupeKey)) {
            return false;
          }
          seen.add(job.dedupeKey);
          return true;
        });
        if (newJobs.length > 0) {
          const result = await prisma.ingestionJob.createMany({ data: newJobs });
          created += result.count;
        }
      }
      return created;
    },
    async findActiveCatalogIngestionJob() {
      if (!prisma.ingestionJob.findFirst) {
        throw new Error('findActiveCatalogIngestionJob requires Prisma ingestionJob.findFirst support');
      }

      return prisma.ingestionJob.findFirst({
        where: {
          type: {
            in: ['CATALOG_REFRESH', 'FETCH', 'NORMALIZE'],
          },
          source: {
            in: ['schedule', 'daily_target_fill'],
          },
          status: {
            in: ACTIVE_JOB_STATUSES,
          },
        },
        orderBy: {
          createdAt: 'asc',
        },
      });
    },
    async claimNextJob(now = new Date()) {
      if (!prisma.ingestionJob.updateManyAndReturn) {
        throw new Error('claimNextJob requires Prisma ingestionJob.updateManyAndReturn support');
      }

      const claimWhere = {
        status: 'QUEUED',
        availableAt: { lte: now },
        ...(allowedJobTypes.length > 0 ? { type: { in: allowedJobTypes } } : {}),
      };
      const candidate = await prisma.ingestionJob.findFirst({
        where: claimWhere,
        orderBy: [
          { priority: 'desc' },
          { availableAt: 'asc' },
          { createdAt: 'asc' },
        ],
        select: { id: true },
      });

      if (!candidate) {
        return null;
      }

      const [claimed] = await prisma.ingestionJob.updateManyAndReturn({
        where: { ...claimWhere, id: candidate.id },
        data: {
          status: 'RUNNING',
          claimToken: randomUUID(),
          lockedAt: now,
          startedAt: now,
          lastHeartbeatAt: now,
          errorMessage: null,
        },
      });
      return claimed ?? null;
    },
    async completeJob(
      claim: IngestionClaim,
      details: Record<string, any> = {},
      applyEffects?: (store: IngestionJobEffects) => Promise<void>,
    ): Promise<boolean> {
      const data = {
        status: 'COMPLETED',
        completedAt: new Date(),
        errorMessage: null,
        payload: details.payload ?? undefined,
      };
      if (!applyEffects) {
        return updateClaim(claim, data);
      }
      if (!prisma.$transaction) {
        throw new Error('Job completion with effects requires Prisma transaction support');
      }

      // Acquire the claim row before any downstream writes. Everything commits or rolls back together.
      // Provider requests run before this transaction starts.
      return prisma.$transaction(async (tx: IngestionDatabase) => {
        if (!(await updateClaim(claim, data, tx))) {
          return false;
        }

        await applyEffects(createPrismaIngestionStore(tx, options, true));
        return true;
      }, { timeout: COMPLETION_TRANSACTION_TIMEOUT_MS });
    },
    async rescheduleJob(claim: IngestionClaim, details: { errorMessage: string; availableAt: Date }) {
      return updateClaim(claim, {
        status: 'QUEUED',
        attempts: { increment: 1 },
        availableAt: details.availableAt,
        failedAt: new Date(),
        errorMessage: details.errorMessage,
      });
    },
    async deferJob(claim: IngestionClaim, details: { availableAt: Date; reason?: string | null }) {
      return updateClaim(claim, {
        status: 'QUEUED',
        availableAt: details.availableAt,
        errorMessage: details.reason ?? null,
      });
    },
    async recoverStaleRunningJobs(
      now = new Date(),
      options: { staleAfterMinutes?: number; limit?: number } = {},
    ) {
      if (!prisma.ingestionJob.findMany || !prisma.ingestionJob.updateMany) {
        throw new Error('recoverStaleRunningJobs requires Prisma ingestionJob.findMany and updateMany support');
      }

      const staleAfterMinutes = options.staleAfterMinutes ?? 15;
      const staleBefore = new Date(now);
      staleBefore.setUTCMinutes(staleBefore.getUTCMinutes() - staleAfterMinutes);
      const staleWhere = {
        status: 'RUNNING',
        OR: [
          { lastHeartbeatAt: { lte: staleBefore } },
          { lastHeartbeatAt: null, lockedAt: { lte: staleBefore } },
        ],
      };
      const staleJobs = await prisma.ingestionJob.findMany({
        where: staleWhere,
        orderBy: { lockedAt: 'asc' },
        take: options.limit ?? 25,
        select: { id: true, claimToken: true },
      });

      let recovered = 0;
      for (const staleJob of staleJobs) {
        const result = await prisma.ingestionJob.updateMany({
          where: { ...staleWhere, id: staleJob.id, claimToken: staleJob.claimToken },
          data: {
            status: 'QUEUED',
            attempts: { increment: 1 },
            availableAt: now,
            failedAt: now,
            errorMessage: 'stale_running_job_recovered',
            ...RELEASE_CLAIM,
          },
        });
        recovered += result.count;
      }

      return recovered;
    },
    async deadLetterJob(claim: IngestionClaim, details: { errorMessage: string }) {
      return updateClaim(claim, {
        status: 'DEAD_LETTERED',
        attempts: { increment: 1 },
        failedAt: new Date(),
        errorMessage: details.errorMessage,
      });
    },
    async createSnapshot(data: any) {
      if (!prisma.ingestionSnapshot) {
        throw new Error('createSnapshot requires Prisma ingestionSnapshot support');
      }

      return prisma.ingestionSnapshot.create({ data, select: { id: true } });
    },
    async getSnapshotById(snapshotId: string) {
      if (!prisma.ingestionSnapshot) {
        throw new Error('getSnapshotById requires Prisma ingestionSnapshot support');
      }

      return prisma.ingestionSnapshot.findUnique({ where: { id: snapshotId } });
    },
    async deleteSnapshotById(snapshotId: string) {
      if (!prisma.ingestionSnapshot?.deleteMany) {
        throw new Error('deleteSnapshotById requires Prisma ingestionSnapshot.deleteMany support');
      }

      const result = await prisma.ingestionSnapshot.deleteMany({
        where: { id: snapshotId },
      });

      return result.count;
    },
    async upsertMovie(movie: Record<string, any>) {
      if (!prisma.movie) {
        throw new Error('upsertMovie requires Prisma movie support');
      }

      // A re-fetch that comes back without artwork must not erase a poster we already have.
      const { posterPath, ...withoutPoster } = movie;
      return prisma.movie.upsert({
        where: {
          tmdbId_mediaType: {
            tmdbId: movie.tmdbId,
            mediaType: movie.mediaType,
          },
        },
        update: posterPath ? movie : withoutPoster,
        create: movie,
        select: { id: true },
      });
    },
    async getMovieCount() {
      if (!prisma.movie?.count) {
        throw new Error('getMovieCount requires Prisma movie.count support');
      }

      return prisma.movie.count({});
    },
    async countMoviesCreatedSince(since: Date) {
      if (!prisma.movie?.count) {
        throw new Error('countMoviesCreatedSince requires Prisma movie.count support');
      }

      return prisma.movie.count({
        where: {
          createdAt: {
            gte: since,
          },
        },
      });
    },
    async listExistingTmdbIds(tmdbIds: number[], mediaType: 'movie' | 'tv') {
      if (!prisma.movie?.findMany) {
        throw new Error('listExistingTmdbIds requires Prisma movie.findMany support');
      }

      if (tmdbIds.length === 0) {
        return [];
      }

      const rows = await prisma.movie.findMany({
        where: {
          tmdbId: { in: tmdbIds },
          mediaType,
        },
        select: { tmdbId: true },
      });
      return rows.map((row: { tmdbId: number }) => row.tmdbId);
    },
    async replacePlatformAvailability(movieId: number, records: Array<Record<string, any>>) {
      const replace = async (database: IngestionDatabase) => {
        if (!database.platformAvailability) {
          throw new Error('replacePlatformAvailability requires Prisma platformAvailability support');
        }

        const regions = Array.from(new Set(records.map((record) => record.region)));
        await database.platformAvailability.deleteMany({
          where: {
            movieId,
            ...(regions.length > 0 ? { region: { in: regions } } : {}),
          },
        });
        if (records.length > 0) {
          await database.platformAvailability.createMany({ data: records });
        }
      };

      if (transactionScoped) {
        return replace(prisma);
      }
      if (!prisma.$transaction) {
        throw new Error('replacePlatformAvailability requires Prisma transaction support');
      }
      return prisma.$transaction(replace);
    },
    async findMovieById(movieId: number) {
      if (!prisma.movie) {
        throw new Error('findMovieById requires Prisma movie support');
      }

      return prisma.movie.findUnique({
        where: { id: movieId },
        select: { id: true, imdbId: true },
      });
    },
    async updateMovieById(movieId: number, data: Record<string, any>) {
      if (!prisma.movie) {
        throw new Error('updateMovieById requires Prisma movie support');
      }

      return prisma.movie.update({
        where: { id: movieId },
        data,
        select: { id: true },
      });
    },
    async updateMovieByTmdbId(tmdbId: number, mediaType: 'movie' | 'tv', data: Record<string, any>) {
      if (!prisma.movie) {
        throw new Error('updateMovieByTmdbId requires Prisma movie support');
      }

      return prisma.movie.update({
        where: {
          tmdbId_mediaType: {
            tmdbId,
            mediaType,
          },
        },
        data,
        select: { id: true },
      });
    },
    async replayJob(jobId: string, now = new Date()) {
      if (!prisma.ingestionJob.updateManyAndReturn) {
        throw new Error('replayJob requires Prisma ingestionJob.updateManyAndReturn support');
      }

      const [replayed] = await prisma.ingestionJob.updateManyAndReturn({
        where: { id: jobId },
        data: {
          status: 'QUEUED',
          attempts: 0,
          availableAt: now,
          startedAt: null,
          completedAt: null,
          failedAt: null,
          errorMessage: null,
          ...RELEASE_CLAIM,
        },
      });
      return replayed ?? null;
    },
    async listShadowJobs(limit = 50) {
      if (!prisma.ingestionJob.findMany) {
        throw new Error('listShadowJobs requires Prisma ingestionJob.findMany support');
      }

      return prisma.ingestionJob.findMany({
        where: { shadowMode: true },
        orderBy: { createdAt: 'desc' },
        take: limit,
      });
    },
    async deleteExpiredSnapshots(now = new Date()) {
      if (!prisma.ingestionSnapshot?.deleteMany) {
        throw new Error('deleteExpiredSnapshots requires Prisma ingestionSnapshot.deleteMany support');
      }

      const result = await prisma.ingestionSnapshot.deleteMany({
        where: {
          expiresAt: {
            lte: now,
          },
        },
      });

      return result.count;
    },
    async getInternalState(key: string) {
      if (!prisma.ingestionSnapshot?.findFirst) {
        throw new Error('getInternalState requires Prisma ingestionSnapshot.findFirst support');
      }

      const snapshot = await prisma.ingestionSnapshot.findFirst({
        where: {
          source: 'INTERNAL',
          externalId: key,
        },
        orderBy: { createdAt: 'desc' },
        select: {
          payload: true,
          createdAt: true,
        },
      });

      return snapshot ? { value: snapshot.payload, updatedAt: snapshot.createdAt } : null;
    },
    async setInternalState(key: string, value: unknown, now = new Date()) {
      if (!prisma.ingestionSnapshot?.create || !prisma.ingestionSnapshot?.deleteMany) {
        throw new Error('setInternalState requires Prisma ingestionSnapshot.create and deleteMany support');
      }

      await prisma.ingestionSnapshot.deleteMany({
        where: {
          source: 'INTERNAL',
          externalId: key,
        },
      });

      const expiresAt = new Date(now);
      expiresAt.setUTCFullYear(expiresAt.getUTCFullYear() + 20);

      return prisma.ingestionSnapshot.create({
        data: {
          source: 'INTERNAL',
          externalId: key,
          region: DEFAULT_REGION,
          payload: value as any,
          expiresAt,
          createdAt: now,
        },
      });
    },
    async getOmdbUsage(now = new Date()) {
      if (!prisma.ingestionJob.count) {
        throw new Error('getOmdbUsage requires Prisma ingestionJob.count support');
      }

      const dayStart = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate()));
      const dayEnd = new Date(dayStart);
      dayEnd.setUTCDate(dayEnd.getUTCDate() + 1);

      const [regular, retries] = await Promise.all([
        prisma.ingestionJob.count({
          where: {
            type: 'DEEP_ENRICH',
            status: 'COMPLETED',
            shadowMode: false,
            attempts: 0,
            completedAt: {
              gte: dayStart,
              lt: dayEnd,
            },
          },
        }),
        prisma.ingestionJob.count({
          where: {
            type: 'DEEP_ENRICH',
            status: 'COMPLETED',
            shadowMode: false,
            attempts: {
              gt: 0,
            },
            completedAt: {
              gte: dayStart,
              lt: dayEnd,
            },
          },
        }),
      ]);

      return {
        regular,
        retries,
        total: regular + retries,
        dayStart,
        dayEnd,
      };
    },
    async countQueuedAndRunningJobs(options: { allowedJobTypes?: readonly string[] } = {}) {
      if (!prisma.ingestionJob.count) {
        throw new Error('countQueuedAndRunningJobs requires Prisma ingestionJob.count support');
      }

      const where: Record<string, any> = {
        status: {
          in: ACTIVE_JOB_STATUSES,
        },
      };

      const types = (options.allowedJobTypes ?? allowedJobTypes).filter(Boolean);
      if (types.length > 0) {
        where.type = { in: types };
      }

      return prisma.ingestionJob.count({ where });
    },
    async countQueuedJobsByType(type: string) {
      if (!prisma.ingestionJob.count) {
        throw new Error('countQueuedJobsByType requires Prisma ingestionJob.count support');
      }

      return prisma.ingestionJob.count({
        where: {
          type,
          status: {
            in: ACTIVE_JOB_STATUSES,
          },
        },
      });
    },
    async getOperatorSnapshot(now = new Date(), options: { staleAfterMinutes?: number; limit?: number } = {}) {
      if (!prisma.ingestionJob.findMany || !prisma.ingestionJob.count) {
        throw new Error('getOperatorSnapshot requires Prisma ingestionJob.findMany and count support');
      }

      const staleAfterMinutes = options.staleAfterMinutes ?? 15;
      const staleBefore = new Date(now);
      staleBefore.setUTCMinutes(staleBefore.getUTCMinutes() - staleAfterMinutes);

      const [queued, running, deadLettered, queuedJobs, staleRunning, completedRefreshes, throttledJobs] =
        await Promise.all([
          prisma.ingestionJob.count({ where: { status: 'QUEUED' } }),
          prisma.ingestionJob.count({ where: { status: 'RUNNING' } }),
          prisma.ingestionJob.count({ where: { status: 'DEAD_LETTERED' } }),
          prisma.ingestionJob.findMany({
            where: { status: 'QUEUED' },
            orderBy: [{ priority: 'desc' }, { createdAt: 'asc' }],
            take: options.limit ?? 200,
            select: {
              type: true,
              createdAt: true,
            },
          }),
          prisma.ingestionJob.findMany({
            where: {
              status: 'RUNNING',
              OR: [
                { lastHeartbeatAt: { lte: staleBefore } },
                { lastHeartbeatAt: null, lockedAt: { lte: staleBefore } },
              ],
            },
            orderBy: { lockedAt: 'asc' },
            take: 25,
            select: {
              id: true,
              type: true,
              source: true,
              lockedAt: true,
              lastHeartbeatAt: true,
            },
          }),
          prisma.ingestionJob.findMany({
            where: {
              type: 'CATALOG_REFRESH',
              status: 'COMPLETED',
            },
            orderBy: { completedAt: 'desc' },
            take: 1,
            select: {
              completedAt: true,
            },
          }),
          prisma.ingestionJob.findMany({
            where: {
              errorMessage: {
                contains: '429',
              },
            },
            orderBy: { updatedAt: 'desc' },
            take: 50,
            select: {
              source: true,
            },
          }),
        ]);

      const jobsByType = queuedJobs.reduce((acc: Record<string, number>, job: { type: string }) => {
        acc[job.type] = (acc[job.type] ?? 0) + 1;
        return acc;
      }, {});

      const throttledSourcesMap = throttledJobs.reduce((acc: Record<string, number>, job: { source: string }) => {
        const key = String(job.source).toUpperCase();
        acc[key] = (acc[key] ?? 0) + 1;
        return acc;
      }, {});

      return {
        queued,
        running,
        deadLettered,
        staleRunning,
        oldestQueuedAt: queuedJobs[0]?.createdAt ?? null,
        latestCatalogRefreshCompletedAt: completedRefreshes[0]?.completedAt ?? null,
        jobsByType,
        throttledSources: Object.entries(throttledSourcesMap).map(([source, count]) => ({
          source,
          count: Number(count),
        })),
      };
    },
  };
};

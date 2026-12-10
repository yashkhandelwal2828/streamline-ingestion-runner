import { getDailyExportEntries } from '../services/tmdb';
import { syncTitlePopularity } from '../services/popularity/sync';
import { createPrismaPopularityStore } from '../services/popularity/prismaStore';
import { createScriptContext, disconnectPrisma } from './scriptUtils';

const SCRIPT_NAME = 'ingestion:title-popularity';

/**
 * Daily job: copies TMDB popularity for every catalog title into TitlePopularity.
 * Uses TMDB's public daily id export (no per-title API calls).
 *
 * Env:
 *   TITLE_POPULARITY_DRY_RUN=true   match and report only; no database writes
 */
const main = async () => {
  const dryRun = ['true', '1', 'yes'].includes(String(process.env.TITLE_POPULARITY_DRY_RUN ?? '').toLowerCase());
  const { prisma } = createScriptContext();
  try {
    const summary = await syncTitlePopularity({
      store: createPrismaPopularityStore(prisma),
      fetchExport: (mediaType) => getDailyExportEntries(mediaType),
      log: (message, data) => console.log(JSON.stringify({ script: SCRIPT_NAME, message, ...data })),
    }, { dryRun });
    if (summary.failed.length === 2) throw new Error('Both TMDB exports failed');
  } finally {
    await disconnectPrisma(prisma);
  }
};

main().catch((error) => {
  console.error(`[${SCRIPT_NAME}] failed`, error);
  process.exitCode = 1;
});

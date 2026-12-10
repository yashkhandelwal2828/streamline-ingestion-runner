import type { PrismaClient } from '@prisma/client';
import type { PopularityRow, PopularityStore } from './sync';

export const createPrismaPopularityStore = (prisma: PrismaClient): PopularityStore => ({
  catalogKeys: () => prisma.movie.findMany({ select: { tmdbId: true, mediaType: true } }),
  async upsert(rows: PopularityRow[], refreshedAt: Date) {
    if (rows.length === 0) return;
    await prisma.$executeRaw`
      INSERT INTO "TitlePopularity" ("tmdbId", "mediaType", "popularity", "refreshedAt")
      SELECT t.id, t.media, t.pop, ${refreshedAt}
      FROM unnest(${rows.map((r) => r.tmdbId)}::int[], ${rows.map((r) => r.mediaType)}::text[], ${rows.map((r) => r.popularity)}::float8[])
        AS t(id, media, pop)
      ON CONFLICT ("tmdbId", "mediaType")
      DO UPDATE SET "popularity" = EXCLUDED."popularity", "refreshedAt" = EXCLUDED."refreshedAt"`;
  },
  prune: (before: Date) => prisma.$executeRaw`DELETE FROM "TitlePopularity" WHERE "refreshedAt" < ${before}`,
});

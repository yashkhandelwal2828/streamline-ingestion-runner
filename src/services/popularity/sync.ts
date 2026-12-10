import type { ExportEntry } from '../tmdb';

export type MediaType = 'movie' | 'tv';

export type PopularityRow = { tmdbId: number; mediaType: MediaType; popularity: number };

export interface PopularityStore {
  /** Every (tmdbId, mediaType) the catalog holds. Only these are written, so the table stays small. */
  catalogKeys(): Promise<Array<{ tmdbId: number; mediaType: string }>>;
  upsert(rows: PopularityRow[], refreshedAt: Date): Promise<void>;
  /** Removes rows not refreshed since `before` (titles that left TMDB's export or the catalog). */
  prune(before: Date): Promise<number>;
}

export type PopularitySyncDeps = {
  store: PopularityStore;
  fetchExport: (mediaType: MediaType) => Promise<{ dateKey: string; entries: ExportEntry[] }>;
  log?: (message: string, data?: Record<string, unknown>) => void;
  now?: () => Date;
};

export type PopularitySyncOptions = { chunkSize?: number; staleAfterDays?: number; dryRun?: boolean };

/** Keeps only export rows the catalog holds, with a finite non-negative popularity. */
export const selectCatalogRows = (
  mediaType: MediaType,
  entries: ExportEntry[],
  catalog: ReadonlySet<number>,
): PopularityRow[] => {
  const rows: PopularityRow[] = [];
  for (const entry of entries) {
    if (!catalog.has(entry.id) || !Number.isFinite(entry.popularity) || entry.popularity < 0) continue;
    rows.push({ tmdbId: entry.id, mediaType, popularity: entry.popularity });
  }
  return rows;
};

/**
 * Daily job body: reads TMDB's daily id exports (movie + tv), keeps titles present in the catalog,
 * and upserts their popularity. A media type whose export cannot be fetched is skipped, and nothing
 * is pruned that run, so a TMDB outage never empties the table.
 */
export async function syncTitlePopularity(deps: PopularitySyncDeps, options: PopularitySyncOptions = {}) {
  const log = deps.log ?? (() => {});
  const now = (deps.now ?? (() => new Date()))();
  const chunkSize = Math.max(100, options.chunkSize ?? 5000);
  const staleAfterDays = Math.max(2, options.staleAfterDays ?? 14);

  const keys = await deps.store.catalogKeys();
  const catalog: Record<MediaType, Set<number>> = { movie: new Set(), tv: new Set() };
  for (const key of keys) {
    if (key.mediaType === 'movie' || key.mediaType === 'tv') catalog[key.mediaType].add(key.tmdbId);
  }

  const summary = { catalog: keys.length, written: 0, pruned: 0, failed: [] as MediaType[], exports: {} as Record<string, string> };
  for (const mediaType of ['movie', 'tv'] as const) {
    let rows: PopularityRow[];
    try {
      const { dateKey, entries } = await deps.fetchExport(mediaType);
      summary.exports[mediaType] = dateKey;
      rows = selectCatalogRows(mediaType, entries, catalog[mediaType]);
    } catch (error: any) {
      summary.failed.push(mediaType);
      log('export failed', { mediaType, error: error?.message ?? String(error) });
      continue;
    }
    log('export matched', { mediaType, matched: rows.length, catalog: catalog[mediaType].size });
    if (options.dryRun) continue;
    for (let index = 0; index < rows.length; index += chunkSize) {
      await deps.store.upsert(rows.slice(index, index + chunkSize), now);
    }
    summary.written += rows.length;
  }

  if (!options.dryRun && summary.failed.length === 0) {
    summary.pruned = await deps.store.prune(new Date(now.getTime() - staleAfterDays * 86_400_000));
  }
  log('done', summary);
  return summary;
}

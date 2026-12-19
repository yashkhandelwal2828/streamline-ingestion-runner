import axios from 'axios';
import dotenv from 'dotenv';
import zlib from 'node:zlib';
import readline from 'node:readline';
import { getTmdbMax429BackoffSeconds, getTmdbRequestsPerSecond } from './ingestion/queueConfig';

dotenv.config();

const TMDB_API_URL = 'https://api.themoviedb.org/3';
const TMDB_EXPORTS_URL = 'http://files.tmdb.org/p/exports';
const TMDB_MAX_RATE_LIMIT_PENALTY_MS = 2000;

let nextAllowedTmdbRequestAt = 0;
let rateLimitPenaltyMs = 0;

const getTmdbBaseRequestSpacingMs = () => {
  const requestsPerSecond = getTmdbRequestsPerSecond();
  return Math.max(25, Math.ceil(1000 / requestsPerSecond));
};

const getTmdbClient = () => {
  const apiKey = process.env.TMDB_API_KEY;
  if (!apiKey) {
    throw new Error('Missing TMDB_API_KEY in .env file');
  }

  return axios.create({
    baseURL: TMDB_API_URL,
    params: {
      api_key: apiKey,
    },
    timeout: 30_000, // 30s so slow responses don't hang forever
  });
};

const waitFor = async (ms: number) =>
  new Promise<void>((resolve) => {
    setTimeout(resolve, ms);
  });

const throttleTmdbRequest = async () => {
  const now = Date.now();
  // Reserve before waiting so simultaneous callers never wake in the same slot.
  const slot = Math.max(now, nextAllowedTmdbRequestAt);
  nextAllowedTmdbRequestAt = slot + getTmdbBaseRequestSpacingMs() + rateLimitPenaltyMs;
  if (slot > now) await waitFor(slot - now);
};

const registerTmdbRateLimit = (retryAfterHeader?: string | number | null) => {
  const retryAfterSeconds = Number.parseInt(String(retryAfterHeader ?? ''), 10);
  const retryAfterMs = Number.isFinite(retryAfterSeconds) && retryAfterSeconds > 0
    ? Math.min(retryAfterSeconds * 1000, getTmdbMax429BackoffSeconds() * 1000)
    : 0;

  const penaltyBump = rateLimitPenaltyMs === 0 ? 200 : Math.ceil(rateLimitPenaltyMs * 1.5);
  rateLimitPenaltyMs = Math.min(
    TMDB_MAX_RATE_LIMIT_PENALTY_MS,
    Math.max(retryAfterMs, penaltyBump),
  );
};

const registerTmdbSuccess = () => {
  if (rateLimitPenaltyMs === 0) {
    return;
  }

  rateLimitPenaltyMs = Math.max(0, rateLimitPenaltyMs - 75);
};

const redactTmdbApiKey = (value: string) =>
  value.replace(/([?&]api_key=)[^&\s]+/gi, '$1[redacted]');

const buildTmdbErrorSummary = (error: any) => {
  const config = error?.config ?? {};
  const request = error?.request ?? {};
  const rawUrl = String(config.url ?? request.path ?? request._currentUrl ?? '');
  const rawBaseUrl = String(config.baseURL ?? '');
  const path = rawUrl.startsWith('http')
    ? redactTmdbApiKey(rawUrl)
    : redactTmdbApiKey(`${rawBaseUrl}${rawUrl}`);

  return {
    message: error instanceof Error ? error.message : String(error ?? 'Unknown TMDB error'),
    code: error?.code,
    status: error?.response?.status,
    method: config.method ? String(config.method).toUpperCase() : undefined,
    path: path || undefined,
  };
};

const logTmdbError = (label: string, error: unknown) => {
  console.error(label, buildTmdbErrorSummary(error));
};

const withTmdbGovernor = async <T>(fn: () => Promise<T>) => {
  await throttleTmdbRequest();

  try {
    const result = await fn();
    registerTmdbSuccess();
    return result;
  } catch (error: any) {
    if (error?.response?.status === 429) {
      registerTmdbRateLimit(error?.response?.headers?.['retry-after']);
    }
    throw error;
  }
};

/** Retryable network errors - TMDB may close connections under load (ECONNRESET) or rate-limit (429). */
function isRetryableError(err: any): boolean {
  const code = err?.code ?? err?.response?.status;
  return (
    code === 'ECONNRESET' ||
    code === 'ETIMEDOUT' ||
    code === 'ECONNABORTED' ||
    code === 'ENOTFOUND' ||
    code === 429
  );
}

async function withRetry<T>(fn: () => Promise<T>, label: string, maxAttempts = 3): Promise<T> {
  let lastError: any;
  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    try {
      return await fn();
    } catch (err: any) {
      lastError = err;
      if (attempt < maxAttempts && isRetryableError(err)) {
        const delayMs = Math.min(1000 * Math.pow(2, attempt - 1), 8000);
        console.warn(`${label}: ${err?.code || err?.message} (attempt ${attempt}/${maxAttempts}), retrying in ${delayMs}ms...`);
        await new Promise((r) => setTimeout(r, delayMs));
      } else {
        throw err;
      }
    }
  }
  throw lastError;
}

export const discoverMovies = async (page: number = 1, options: { releaseDateGte?: string, releaseDateLte?: string, withOriginalLanguage?: string, sortBy?: string } = {}) => {
  try {
    const params: any = {
      page,
      sort_by: options.sortBy ?? 'popularity.desc',
    };

    if (options.releaseDateGte) {
      params['primary_release_date.gte'] = options.releaseDateGte;
    }
    if (options.releaseDateLte) {
      params['primary_release_date.lte'] = options.releaseDateLte;
    }
    if (options.withOriginalLanguage) {
      params['with_original_language'] = options.withOriginalLanguage;
    }

    return withRetry(
      () => withTmdbGovernor(() => getTmdbClient().get('/discover/movie', { params })).then((response) => response.data.results),
      `discoverMovies(page ${page})`,
    );
  } catch (error) {
    logTmdbError('Error fetching movies from TMDB:', error);
    throw error;
  }
};

export const getMovieDetails = async (tmdbId: number) => {
  return withRetry(
    () =>
      withTmdbGovernor(() => getTmdbClient().get(`/movie/${tmdbId}`, {
        params: { append_to_response: 'watch/providers,credits,videos' },
      })).then((r) => r.data),
    `getMovieDetails(${tmdbId})`
  ).catch((error) => {
    logTmdbError(`Error fetching details for movie ${tmdbId} from TMDB:`, error);
    throw error;
  });
};

export const getVideos = async (tmdbId: number, mediaType: 'movie' | 'tv') => {
  return withRetry(
    () =>
      withTmdbGovernor(() => getTmdbClient().get(`/${mediaType}/${tmdbId}/videos`)).then((r) => r.data?.results ?? []),
    `getVideos(${mediaType}:${tmdbId})`,
  ).catch((error) => {
    logTmdbError(`Error fetching videos for ${mediaType} ${tmdbId} from TMDB:`, error);
    throw error;
  });
};

export const getGenres = async () => {
  try {
    const response = await withTmdbGovernor(() => getTmdbClient().get('/genre/movie/list'));
    return response.data.genres;
  } catch (error) {
    logTmdbError('Error fetching genres from TMDB:', error);
    throw error;
  }
};

export const getWatchProviders = async () => {
  try {
    const response = await withTmdbGovernor(() => getTmdbClient().get('/watch/providers/movie', {
      params: {
        watch_region: 'IN', // India region
      },
    }));
    return response.data.results;
  } catch (error) {
    logTmdbError('Error fetching watch providers from TMDB:', error);
    throw error;
  }
};

// --- TV Series Endpoints ---

export const discoverTV = async (page: number = 1, options: { releaseDateGte?: string, releaseDateLte?: string, withOriginalLanguage?: string, sortBy?: string } = {}) => {
  try {
    const params: any = {
      page,
      sort_by: options.sortBy === 'primary_release_date.desc'
        ? 'first_air_date.desc'
        : options.sortBy ?? 'popularity.desc',
    };

    if (options.releaseDateGte) {
      params['first_air_date.gte'] = options.releaseDateGte;
    }
    if (options.releaseDateLte) {
      params['first_air_date.lte'] = options.releaseDateLte;
    }
    if (options.withOriginalLanguage) {
      params['with_original_language'] = options.withOriginalLanguage;
    }

    return withRetry(
      () => withTmdbGovernor(() => getTmdbClient().get('/discover/tv', { params })).then((response) => response.data.results),
      `discoverTV(page ${page})`,
    );
  } catch (error) {
    logTmdbError('Error fetching TV series from TMDB:', error);
    throw error;
  }
};

export const getTVDetails = async (tmdbId: number) => {
  return withRetry(
    () =>
      withTmdbGovernor(() => getTmdbClient().get(`/tv/${tmdbId}`, {
        params: { append_to_response: 'watch/providers,credits,external_ids,videos' },
      })).then((r) => r.data),
    `getTVDetails(${tmdbId})`
  ).catch((error) => {
    logTmdbError(`Error fetching details for TV ${tmdbId} from TMDB:`, error);
    throw error;
  });
};

export const getTVGenres = async () => {
  try {
    const response = await withTmdbGovernor(() => getTmdbClient().get('/genre/tv/list'));
    return response.data.genres;
  } catch (error) {
    logTmdbError('Error fetching TV genres from TMDB:', error);
    throw error;
  }
};

export type TmdbTitleSearchOptions = { year?: number | null };

/** Title search used by the Netflix Top 10 matcher; shares the TMDB governor and retry policy. */
export const searchTitle = async (query: string, mediaType: 'movie' | 'tv', options: TmdbTitleSearchOptions = {}) => {
  const params: Record<string, string | number | boolean> = { query, include_adult: false, language: 'en-US', page: 1 };
  if (options.year) {
    params[mediaType === 'movie' ? 'year' : 'first_air_date_year'] = options.year;
  }
  return withRetry(
    () => withTmdbGovernor(() => getTmdbClient().get(`/search/${mediaType}`, { params })).then((response) => response.data?.results ?? []),
    `searchTitle(${mediaType}:${query})`,
  ).catch((error) => {
    logTmdbError(`Error searching TMDB ${mediaType} for "${query}":`, error);
    throw error;
  });
};

/** /search/multi, filtered by the caller to the wanted media type. */
export const searchMulti = async (query: string) =>
  withRetry(
    () => withTmdbGovernor(() => getTmdbClient().get('/search/multi', { params: { query, include_adult: false, language: 'en-US', page: 1 } })).then((response) => response.data?.results ?? []),
    `searchMulti(${query})`,
  ).catch((error) => {
    logTmdbError(`Error searching TMDB multi for "${query}":`, error);
    throw error;
  });

/** Alternative (regional/translated) titles for one TMDB entry. */
export const getAlternativeTitles = async (tmdbId: number, mediaType: 'movie' | 'tv'): Promise<string[]> =>
  withRetry(
    () => withTmdbGovernor(() => getTmdbClient().get(`/${mediaType}/${tmdbId}/alternative_titles`)).then((response) => {
      const rows: Array<{ title?: string }> = response.data?.titles ?? response.data?.results ?? [];
      return rows.map((row) => row.title).filter((value): value is string => typeof value === 'string' && value.length > 0);
    }),
    `getAlternativeTitles(${mediaType}:${tmdbId})`,
  ).catch((error) => {
    logTmdbError(`Error fetching alternative titles for ${mediaType} ${tmdbId}:`, error);
    throw error;
  });

/**
 * Posters for one title across the languages that matter. /movie/{id} only returns a poster_path for the
 * request language, so regional titles whose artwork is tagged Hindi, Tamil, etc. can come back null.
 */
export const getPosterCandidates = async (tmdbId: number, mediaType: 'movie' | 'tv', originalLanguage?: string | null) => {
  const languages = [...new Set([originalLanguage, 'en', 'null'].filter((value): value is string => Boolean(value)))];
  return withRetry(
    () => withTmdbGovernor(() => getTmdbClient().get(`/${mediaType}/${tmdbId}/images`, { params: { include_image_language: languages.join(',') } }))
      .then((response) => (response.data?.posters ?? []) as Array<{ file_path?: string; iso_639_1?: string | null; vote_average?: number; vote_count?: number }>),
    `getPosterCandidates(${mediaType}:${tmdbId})`,
  ).catch((error) => {
    logTmdbError(`Error fetching posters for ${mediaType} ${tmdbId}:`, error);
    throw error;
  });
};

export const summarizeTmdbErrorForLog = buildTmdbErrorSummary;

type ExportMediaType = 'movie' | 'tv';

const getExportFileCandidates = (mediaType: ExportMediaType, date: Date) => {
  const mm = String(date.getUTCMonth() + 1).padStart(2, '0');
  const dd = String(date.getUTCDate()).padStart(2, '0');
  const yyyy = String(date.getUTCFullYear());
  const suffix = `${mm}_${dd}_${yyyy}.json.gz`;

  if (mediaType === 'movie') {
    return [`movie_ids_${suffix}`];
  }

  return [`tv_series_ids_${suffix}`, `tv_ids_${suffix}`];
};

const parseExportIdsFromStream = async (compressedStream: NodeJS.ReadableStream) => {
  const gunzip = zlib.createGunzip();
  const stream = compressedStream.pipe(gunzip);
  const lineReader = readline.createInterface({
    input: stream,
    crlfDelay: Infinity,
  });

  const ids: number[] = [];

  for await (const rawLine of lineReader) {
    const line = String(rawLine).trim();
    if (!line) {
      continue;
    }

    try {
      const payload = JSON.parse(line);
      const numericId = Number.parseInt(String(payload?.id ?? ''), 10);
      if (Number.isInteger(numericId) && numericId > 0) {
        ids.push(numericId);
      }
    } catch {
      // Ignore malformed lines so one bad record does not fail the entire export.
    }
  }

  return ids;
};

export const getDailyExportIds = async (
  mediaType: ExportMediaType,
  now: Date = new Date(),
): Promise<{ dateKey: string; ids: number[] }> => {
  const dayOffsets = [1, 2, 0];

  for (const offset of dayOffsets) {
    const date = new Date(now);
    date.setUTCDate(date.getUTCDate() - offset);
    const candidates = getExportFileCandidates(mediaType, date);

    for (const filename of candidates) {
      const url = `${TMDB_EXPORTS_URL}/${filename}`;
      try {
        const response = await axios.get(url, { responseType: 'stream', timeout: 90_000 });
        const ids = await parseExportIdsFromStream(response.data);
        return {
          dateKey: filename,
          ids,
        };
      } catch (error: any) {
        if (error?.response?.status !== 404) {
          console.warn(`Failed to fetch TMDB daily export ${filename}:`, error?.message ?? error);
        }
      }
    }
  }

  throw new Error(`Unable to fetch TMDB daily export for media type: ${mediaType}`);
};

export type ExportEntry = { id: number; popularity: number };

/**
 * Every TMDB id in the daily export, most popular first. Adult titles and movie "video" entries
 * (compilations, recorded events) are left out. The export carries only id, popularity and those flags.
 */
export const getDailyExportEntries = async (
  mediaType: ExportMediaType,
  now: Date = new Date(),
): Promise<{ dateKey: string; entries: ExportEntry[] }> => {
  for (const offset of [1, 2, 0]) {
    const date = new Date(now);
    date.setUTCDate(date.getUTCDate() - offset);
    for (const filename of getExportFileCandidates(mediaType, date)) {
      try {
        const response = await axios.get(`${TMDB_EXPORTS_URL}/${filename}`, { responseType: 'stream', timeout: 120_000 });
        const lines = readline.createInterface({ input: response.data.pipe(zlib.createGunzip()), crlfDelay: Infinity });
        const entries: ExportEntry[] = [];
        for await (const raw of lines) {
          try {
            const row = JSON.parse(String(raw));
            const id = Number.parseInt(String(row?.id ?? ''), 10);
            if (!Number.isInteger(id) || id <= 0 || row.adult === true || row.video === true) continue;
            entries.push({ id, popularity: Number(row.popularity) || 0 });
          } catch {
            // One malformed line must not fail the whole export.
          }
        }
        entries.sort((a, b) => b.popularity - a.popularity || a.id - b.id);
        return { dateKey: filename, entries };
      } catch (error: any) {
        if (error?.response?.status !== 404) {
          console.warn(`Failed to fetch TMDB daily export ${filename}:`, error?.message ?? error);
        }
      }
    }
  }
  throw new Error(`Unable to fetch TMDB daily export for media type: ${mediaType}`);
};

/** Popular titles released (or premiering) inside a date window, optionally in one original language. */
export const discoverReleasedBetween = async (
  mediaType: 'movie' | 'tv',
  page: number,
  options: { from: string; to: string; language?: string },
): Promise<Array<{ id: number; poster_path?: string | null }>> => {
  const dateField = mediaType === 'movie' ? 'primary_release_date' : 'first_air_date';
  const params: Record<string, string | number | boolean> = {
    page,
    sort_by: 'popularity.desc',
    include_adult: false,
    [`${dateField}.gte`]: options.from,
    [`${dateField}.lte`]: options.to,
  };
  if (options.language) params.with_original_language = options.language;
  return withRetry(
    () => withTmdbGovernor(() => getTmdbClient().get(`/discover/${mediaType}`, { params })).then((response) => response.data.results ?? []),
    `discoverReleasedBetween(${mediaType} page ${page})`,
  );
};

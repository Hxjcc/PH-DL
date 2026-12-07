import { api } from '../api/client'
import type {
  VideoFilters,
  VideoListResponse,
  VideoRecord,
  VideoStats,
} from '../types/api'

export type HistoryStats = Omit<VideoStats, 'baseline_missing_metadata'> &
  Partial<Pick<VideoStats, 'baseline_missing_metadata'>>
export type HistoryFacets = {
  uploaders: string[]
  uploader_labels?: Record<string, string>
  qualities: string[]
}
export type HistoryPage = { items: VideoRecord[]; total: number; page?: number }
export type HistoryMeta = { stats: HistoryStats; facets: HistoryFacets }
export type HistoryPrefetchKind = 'page' | 'hover'

type HistoryPageEntry = HistoryPage & { ts: number }
type HistoryMetaEntry = HistoryMeta & { ts: number }
type HistoryPrefetchEntry = {
  promise: Promise<HistoryPage | null>
  controller: AbortController
  kind: HistoryPrefetchKind
  includesMeta: boolean
}

export const HISTORY_QUERY_CACHE_MAX = 64
export const HISTORY_CACHE_TTL_MS = 90_000

const queryCache = new Map<string, HistoryPageEntry>()
const metaCache = new Map<VideoFilters['site'], HistoryMetaEntry>()
const inflightPrefetches = new Map<string, HistoryPrefetchEntry>()

export function buildHistoryQueryKey(
  filters: Pick<
    VideoFilters,
    'site' | 'search' | 'uploader' | 'status' | 'quality' | 'time_range' | 'sort_by' | 'page' | 'page_size'
  >,
): string {
  return [
    filters.site,
    filters.search.trim(),
    filters.uploader.trim().toLowerCase(),
    filters.status,
    filters.quality,
    filters.time_range,
    filters.sort_by,
    filters.page,
    filters.page_size,
  ].join('\x1f')
}

export function readHistoryQueryCache(key: string): HistoryPage | null {
  const entry = queryCache.get(key)
  if (!entry) return null
  if (Date.now() - entry.ts > HISTORY_CACHE_TTL_MS) {
    queryCache.delete(key)
    return null
  }
  queryCache.delete(key)
  queryCache.set(key, entry)
  return { items: entry.items, total: entry.total, ...(entry.page !== undefined ? { page: entry.page } : {}) }
}

export function writeHistoryQueryCache(key: string, items: VideoRecord[], total: number, page?: number): void {
  queryCache.delete(key)
  queryCache.set(key, { items, total, page, ts: Date.now() })
  if (queryCache.size > HISTORY_QUERY_CACHE_MAX) {
    const oldestKey = queryCache.keys().next().value
    if (oldestKey !== undefined) queryCache.delete(oldestKey)
  }
}

export function readHistoryMetaCache(site: VideoFilters['site']): HistoryMeta | null {
  const entry = metaCache.get(site)
  if (!entry) return null
  if (Date.now() - entry.ts > HISTORY_CACHE_TTL_MS) {
    metaCache.delete(site)
    return null
  }
  return {
    stats: { ...entry.stats },
    facets: {
      uploaders: [...entry.facets.uploaders],
      uploader_labels: { ...(entry.facets.uploader_labels || {}) },
      qualities: [...entry.facets.qualities],
    },
  }
}

export function writeHistoryMetaCache(
  site: VideoFilters['site'],
  stats: HistoryStats,
  facets: HistoryFacets,
): void {
  metaCache.set(site, {
    stats: Object.assign({ published_7d: 0 }, stats),
    facets: {
      uploaders: [...(facets.uploaders || [])],
      uploader_labels: { ...(facets.uploader_labels || {}) },
      qualities: [...(facets.qualities || [])],
    },
    ts: Date.now(),
  })
}

export function getInflightHistoryPrefetch(key: string): HistoryPrefetchEntry | null {
  return inflightPrefetches.get(key) ?? null
}

export function cancelHistoryPrefetches(options: { keepKey?: string; kind?: HistoryPrefetchKind } = {}): void {
  const { keepKey, kind } = options
  for (const [key, entry] of inflightPrefetches.entries()) {
    if (keepKey && key === keepKey) continue
    if (kind && entry.kind !== kind) continue
    entry.controller.abort()
    inflightPrefetches.delete(key)
  }
}

export function invalidateHistoryCaches(): void {
  queryCache.clear()
  metaCache.clear()
  cancelHistoryPrefetches()
}

export function prefetchHistoryQuery(
  query: VideoFilters & { include_meta?: boolean },
  kind: HistoryPrefetchKind,
  fetcher: (
    params: VideoFilters & { include_meta?: boolean },
    options?: { signal?: AbortSignal },
  ) => Promise<VideoListResponse> = api.listVideos,
): void {
  const key = buildHistoryQueryKey(query)
  const includesMeta = query.include_meta !== false
  const existingCache = readHistoryQueryCache(key)
  if (existingCache && (!includesMeta || readHistoryMetaCache(query.site))) return
  const existingInflight = inflightPrefetches.get(key)
  if (existingInflight) {
    if (!includesMeta || existingInflight.includesMeta) return
    existingInflight.controller.abort()
    inflightPrefetches.delete(key)
  }

  if (kind === 'hover') {
    cancelHistoryPrefetches({ keepKey: key, kind: 'hover' })
  }

  const controller = new AbortController()
  const promise = fetcher(query, { signal: controller.signal })
    .then((res) => {
      if (controller.signal.aborted) return null
      const nextItems = res.items || []
      const nextTotal = res.total || 0
      const actualPage = res.page || query.page
      writeHistoryQueryCache(buildHistoryQueryKey({ ...query, page: actualPage }), nextItems, nextTotal, actualPage)
      if (res.stats && res.facets) {
        writeHistoryMetaCache(query.site, res.stats, res.facets)
      }
      return { items: nextItems, total: nextTotal, page: actualPage }
    })
    .catch(() => null)
    .finally(() => {
      if (inflightPrefetches.get(key)?.controller === controller) {
        inflightPrefetches.delete(key)
      }
    })

  inflightPrefetches.set(key, { promise, controller, kind, includesMeta })
}

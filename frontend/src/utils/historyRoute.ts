import type { LocationQuery } from 'vue-router'
import type { SiteKey, VideoFilters, VideoStatus } from '../types/api'

const SITES = new Set(['pornhub', 'xhamster'])
const STATUSES = new Set(['uploaded', 'downloaded', 'baseline'])
const TIME_RANGES = new Set(['published_7d', 'published_30d', 'activity_7d'])
const SORTS = new Set(['activity', 'published'])

export function firstQueryStr(value: LocationQuery[string] | undefined) {
  const raw = Array.isArray(value) ? value[0] : value
  return typeof raw === 'string' ? raw.trim() : ''
}

export function parseHistoryRouteQuery(query: LocationQuery = {}): Omit<VideoFilters, 'page_size'> {
  const site = firstQueryStr(query.site).toLowerCase()
  const status = firstQueryStr(query.status).toLowerCase()
  const timeRange = firstQueryStr(query.time_range)
  const sort = firstQueryStr(query.sort)
  const page = Number.parseInt(firstQueryStr(query.page), 10)
  return {
    site: SITES.has(site) ? site as SiteKey : '',
    search: firstQueryStr(query.q),
    uploader: firstQueryStr(query.uploader),
    status: STATUSES.has(status) ? status as VideoStatus : '',
    quality: firstQueryStr(query.quality),
    time_range: TIME_RANGES.has(timeRange) ? timeRange as VideoFilters['time_range'] : '',
    sort_by: SORTS.has(sort) ? sort as VideoFilters['sort_by'] : 'activity',
    page: Number.isFinite(page) && page > 1 ? page : 1,
  }
}

export function isDefaultHistoryQuery(filters: Omit<VideoFilters, 'page_size'>) {
  return !filters.site && !filters.search && !filters.uploader && !filters.status && !filters.quality &&
    !filters.time_range && filters.sort_by === 'activity' && filters.page === 1
}

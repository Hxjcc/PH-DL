import { markRaw } from 'vue'
import { defineStore } from 'pinia'
import { toast } from 'vue-sonner'
import type { RouteRecordName } from 'vue-router'
import { api } from '../api/client'
import { EventStreamClient } from '../api/ws'
import type {
  JobDetailQuery,
  JobDetailResponse,
  JobItemPageMeta,
  JobItemRecord,
  JobRecord,
  JobStatus,
  JobStatusCounts,
  LiveProgressEntry,
  LogClearWatermark,
  LogEntry,
  OverviewResponse,
  RcloneRemote,
  RuntimeSettings,
  ScanStatusEntry,
  SchedulerStatus,
  SiteKey,
  SubscriptionsResponse,
  TargetRecord,
  TempFileEntry,
  VideoFilters,
  VideoListResponse,
} from '../types/api'
import { appendLiveLog, mergeLogsSnapshot } from '../utils/logBuffer'
import { JOB_LIMITS, HISTORY_PAGE_SIZES, readListPreference, saveListPreference } from '../utils/listPreferences'
import { invalidateHistoryCaches } from '../utils/historyCache'
import { manualUrlSites } from '../utils/jobMeta'
import {
  broadcastSessionLogout, readLogoutTimestamp, readSessionCache, serializeSessionCache, SESSION_CACHE_KEY,
  type HistoryCache, type HistoryViewCache,
} from './sessionCache'

type RouteName = RouteRecordName | null | undefined
type Timer = ReturnType<typeof setTimeout>
type NoticeType = 'info' | 'success' | 'error' | 'warning'
type SubscriptionsCacheEntry = SubscriptionsResponse & { fetchedAt: number }
type SubscriptionsResult = SubscriptionsCacheEntry & { fromCache: boolean }
type ItemUpdates = Map<number, Map<number, JobItemRecord>>

interface AppState {
  authChecked: boolean
  hydratedFromCache: boolean
  authenticated: boolean
  _cacheSuspended: boolean
  _logoutTimestamp: number
  wsConnected: boolean
  overview: OverviewResponse | null
  overviewLoaded: boolean
  jobs: JobRecord[]
  jobsLoaded: boolean
  jobsLoadedAt: number
  jobsLimit: number
  jobsFetchedLimit: number
  _jobsRequestedLimit: number
  tempFiles: TempFileEntry[]
  tempFilesLoaded: boolean
  tempFilesLoadedAt: number
  targetsCache: TargetRecord[] | null
  subscriptionsCache: Record<string, SubscriptionsCacheEntry>
  subscriptionsLastSource: string
  subscriptionsVersion: Partial<Record<SiteKey, number>>
  targetsLoadedAt: number
  targetsMutationVersion: number
  settingsCache: RuntimeSettings | null
  settingsLoadedAt: number
  settingsVersion: number
  rcloneRemotesCache: RcloneRemote[] | null
  historyCache: HistoryCache | null
  historyViewCache: HistoryViewCache | null
  historyLoadedAt: number
  historyRevision: number
  historyAppliedRevision: number
  historyDirty: boolean
  historyPageSize: number
  jobItems: Partial<Record<number, JobItemRecord[]>>
  jobItemMeta: Partial<Record<number, JobItemPageMeta>>
  liveProgress: Partial<Record<string, LiveProgressEntry>>
  schedulerStatus: Partial<Record<number, SchedulerStatus>>
  scanStatus: Partial<Record<number, ScanStatusEntry>>
  cancellingJobIds: Partial<Record<number, number | null>>
  logs: LogEntry[]
  logsLoaded: boolean
  logWatermark: LogClearWatermark | null
  _wsClient: Pick<EventStreamClient, 'connect' | 'disconnect'> | null
  _wsOpenedOnce: boolean
  _wsDisconnectedOnce: boolean
  _wsGraceTimer: Timer | null
  _resyncTimer: Timer | null
  _overviewTimer: Timer | null
  _overviewRequestedAt: number
  _overviewStaleRetry: boolean
  _historyRefreshTimer: Timer | null
  _historyTrailingRefresh: boolean
  _targetsResyncTimer: Timer | null
}

interface RequestResults {
  revalidate: boolean
  overview: OverviewResponse | null | void
  jobs: JobRecord[]
  tempFiles: TempFileEntry[] | void
  targets: TargetRecord[] | void
  settings: RuntimeSettings | null | void
  rclone_remotes: RcloneRemote[] | void
  history: VideoListResponse | void
  logs: LogEntry[] | void
  [key: `jobDetail:${number}`]: JobDetailResponse
  [key: `subscriptions:${SiteKey}:${string}`]: SubscriptionsResult
}

type RequestHandler<T> = (context: { isLatest: () => boolean }) => Promise<T>
type JobDetailCache = Pick<AppState, 'jobs' | 'jobItems' | 'jobItemMeta' | 'liveProgress' | 'authenticated'> & {
  loadJobDetail: (jobId: number, query?: JobDetailQuery) => Promise<JobDetailResponse>
}

export const DEFAULT_HISTORY_FILTERS = Object.freeze<VideoFilters>({
  site: '',
  search: '',
  uploader: '',
  status: '',
  quality: '',
  time_range: '',
  sort_by: 'activity',
  page: 1,
  page_size: 30,
})

const SESSION_PERSIST_MS = 300
const SUBSCRIPTIONS_CACHE_TTL_MS = 30 * 60 * 1000
const HISTORY_TRAILING_REFRESH_MS = 300
const TARGETS_RESYNC_COMPENSATION_MS = 250
const OVERVIEW_STALE_RETRY_MS = 350
const LIVE_PROGRESS_FLUSH_MS = 140
const ITEM_UPDATE_FLUSH_MS = 120
const SCHEDULER_STATUS_FLUSH_MS = 180
const JOB_ITEMS_RELOAD_DEBOUNCE_MS = 240
const JOB_ITEMS_SOFT_RELOAD_DEBOUNCE_MS = 900
const JOB_DETAILS_HISTORY_LIMIT = 8
const DEFAULT_JOB_ITEMS_PAGE_SIZE = 50
export const JOB_PAGINATION_THRESHOLD = 500
const JOB_PAGE_CACHE_MAX_SLICES = 16
const ACTIVE_SLICE_FRESH_MS = 2000
const JOB_RUN_ORDER: Partial<Record<JobStatus, number>> = { queued: 0, scanning: 1, running: 2 }

interface CachedJobItemPage {
  items: JobItemRecord[]
  meta: JobItemPageMeta
  fetchedAt: number
  stale?: boolean
}

const inflight = new Map<keyof RequestResults, Promise<RequestResults[keyof RequestResults]>>()
let sessionEpoch = 0
let persistTimer: Timer | null = null
let persistIdleId: number | null = null
let pendingPersist: AppState | null = null
let persistWindow: Window | undefined
let lastSnapshot: string | null = null
let pendingLiveProgress: Map<number, LiveProgressEntry> | null = null
let liveProgressFlushTimer: Timer | null = null
let pendingSchedulerStatus: Map<number, SchedulerStatus> | null = null
let schedulerStatusFlushTimer: Timer | null = null
let pendingItemUpdates: ItemUpdates | null = null
let itemUpdateFlushTimer: Timer | null = null
const jobItemIndexMap = new Map<number, Map<number, number>>()
const jobItemsReloadTimers = new Map<number, Timer>()
const jobItemsReloadDeadlines = new Map<number, number>()
const jobDetailQueries = new Map<number, Required<JobDetailQuery>>()
const jobDetailInflightQuery = new Map<number, string>()
const jobItemPageCache = new Map<number, Map<string, CachedJobItemPage>>()
const jobItemSlicePrefetches = new Map<string, { request: Promise<JobDetailResponse>; controller: AbortController }>()
const jobItemSliceGenerations = new Map<number, number>()
let nextJobItemSliceGeneration = 0
const jobItemAccessOrder = new Map<number, JobStatus | undefined>()
const jobItemPins = new Map<number, number>()
const detailUpdates: ItemUpdates = new Map()
const detailProgressVersions = new Map<number, Map<number, number>>()
const terminalProgressGuards = new Map<number, number>()
const TERMINAL_PROGRESS_GUARD_MS = 3_000
const MAX_TERMINAL_GUARDS = 2048
let terminalGuardTimer: Timer | null = null
let liveLogVersion = 0

function pruneTerminalGuards(now: number) {
  for (const [id, at] of terminalProgressGuards) {
    const remaining = at + TERMINAL_PROGRESS_GUARD_MS - now
    if (remaining > 0 && terminalProgressGuards.size <= MAX_TERMINAL_GUARDS) {
      if (terminalGuardTimer === null) {
        terminalGuardTimer = setTimeout(() => {
          terminalGuardTimer = null
          pruneTerminalGuards(Date.now())
        }, remaining)
      }
      break
    }
    terminalProgressGuards.delete(id)
  }
}

const deletedJobVersions = new Map<number, number>()
let progressVersion = 0
let deletionVersion = 0

function normalizeSubscriptionSite(site: SiteKey | string | undefined | null): SiteKey {
  return String(site || 'pornhub').toLowerCase() === 'xhamster' ? 'xhamster' : 'pornhub'
}

function defaultJobDetailQueryFor(job: Pick<JobRecord, 'total_items' | 'status'> | null | undefined): Required<JobDetailQuery> | undefined {
  if (job?.status === 'scanning' || Number(job?.total_items || 0) > JOB_PAGINATION_THRESHOLD) {
    return { page: 1, page_size: DEFAULT_JOB_ITEMS_PAGE_SIZE, status: 'all' }
  }
  return undefined
}

function saveJobItemPageSlice(jid: number, sig: string, items: JobItemRecord[], meta: JobItemPageMeta) {
  if (!meta.paginated) return
  let slices = jobItemPageCache.get(jid)
  if (!slices) {
    slices = new Map()
    jobItemPageCache.set(jid, slices)
  }
  slices.delete(sig)
  slices.set(sig, {
    items: markRaw(items),
    meta: { ...meta, status_counts: { ...meta.status_counts } },
    fetchedAt: Date.now(),
    stale: false,
  })
  while (slices.size > JOB_PAGE_CACHE_MAX_SLICES) {
    const oldest = slices.keys().next().value
    if (oldest === undefined) break
    slices.delete(oldest)
  }
}

function abortJobItemSlicePrefetches(jid?: number) {
  for (const [key, entry] of jobItemSlicePrefetches) {
    if (jid !== undefined && !key.startsWith(`${jid}:`)) continue
    jobItemSlicePrefetches.delete(key)
    entry.controller.abort()
  }
}

function advanceJobItemSliceGeneration(jid: number) {
  if (jobItemSliceGenerations.has(jid)) jobItemSliceGenerations.set(jid, ++nextJobItemSliceGeneration)
  abortJobItemSlicePrefetches(jid)
}

function markJobItemPageSlicesStale(jid: number) {
  advanceJobItemSliceGeneration(jid)
  for (const entry of jobItemPageCache.get(jid)?.values() ?? []) entry.stale = true
}

function syncCachedJobItemSlices(
  jid: number,
  updatesById: Map<number, JobItemRecord>,
  affectedStatuses: Set<string>,
) {
  const slices = jobItemPageCache.get(jid)
  if (!slices || slices.size === 0) return
  for (const entry of slices.values()) {
    const sliceStatus = entry.meta.status
    const isRelevant = sliceStatus === 'all' || affectedStatuses.has(sliceStatus)
    if (!isRelevant) continue
    entry.stale = true
    let nextItems: JobItemRecord[] | null = null
    const ensureCopy = () => {
      if (nextItems === null) nextItems = entry.items.slice()
      return nextItems
    }
    for (const [itemId, item] of updatesById) {
      const targetList = nextItems ?? entry.items
      const idx = targetList.findIndex((row) => row.id === itemId)
      if (idx >= 0) {
        const current = targetList[idx]
        if (isOlderItemUpdate(item, current)) continue
        const merged = { ...current, ...item }
        const list = ensureCopy()
        if (sliceStatus !== 'all' && merged.status !== sliceStatus) {
          list.splice(idx, 1)
        } else {
          list[idx] = merged
        }
      } else if (
        sliceStatus !== 'all' &&
        item.status === sliceStatus &&
        entry.meta.page === 1 &&
        targetList.length < entry.meta.page_size
      ) {
        const list = ensureCopy()
        const insertAt = list.findIndex((row) => row.id > item.id)
        if (insertAt >= 0) list.splice(insertAt, 0, item)
        else list.push(item)
      }
    }
    if (nextItems !== null) {
      entry.items = markRaw(nextItems)
    }
  }
}

function invalidateJobItemPageSlices(jid: number) {
  advanceJobItemSliceGeneration(jid)
  jobItemPageCache.delete(jid)
}

function normalizeJobDetailQuery(query?: JobDetailQuery): Required<JobDetailQuery> | undefined {
  if (!query) return undefined
  const rawStatus = String(query.status || '').trim()
  const hasExplicitPagination = query.page != null || query.page_size != null || (Boolean(rawStatus) && rawStatus !== 'all')
  if (!hasExplicitPagination) return undefined
  return {
    page: Math.max(1, Number(query.page || 1)),
    page_size: Math.max(1, Math.min(200, Number(query.page_size || DEFAULT_JOB_ITEMS_PAGE_SIZE))),
    status: rawStatus || 'all',
  }
}

function jobDetailQuerySignature(query?: Required<JobDetailQuery>): string {
  return query ? `${query.page}:${query.page_size}:${query.status}` : 'full'
}

function computeStatusCounts(items: JobItemRecord[]): JobStatusCounts {
  const counts: JobStatusCounts = Object.create(null)
  for (const item of items) {
    const status = String(item?.status || '').trim()
    if (!status) continue
    counts[status] = (counts[status] ?? 0) + 1
  }
  return counts
}

function matchesJobDetailMeta(meta: JobItemPageMeta | undefined, query?: Required<JobDetailQuery>): boolean {
  if (!query) return true
  if (!meta) return false
  if (!meta.paginated) return true
  return (
    meta.status === query.status &&
    meta.page === query.page &&
    meta.page_size === query.page_size
  )
}

function isActiveJobStatus(status: JobStatus | undefined) {
  return status !== undefined && JOB_RUN_ORDER[status] !== undefined
}

function jobListPriority(status: JobStatus) {
  if (status === 'queued') return 1
  return isActiveJobStatus(status) ? 0 : 2
}

function compareJobListOrder(a: JobRecord, b: JobRecord) {
  return jobListPriority(a.status) - jobListPriority(b.status) ||
    String(b.finished_at || b.created_at || '').localeCompare(String(a.finished_at || a.created_at || '')) || b.id - a.id
}

function jobListSummary(job: JobRecord): JobRecord {
  const { params_json, export_text, ...summary } = job
  const urls = summary.params?.urls
  if (params_json === undefined && export_text === undefined && (!urls || urls.length <= 64)) return job
  if (export_text !== undefined) summary.has_export_text = Boolean(export_text)
  if (urls && urls.length > 64) {
    const { urls: _, ...params } = summary.params
    summary.params = { ...params, url_count: urls.length, url_sites: manualUrlSites(urls) }
  }
  return summary
}

function isOlderJobUpdate(job: JobRecord, current: JobRecord | undefined) {
  if (!current) return false
  const revision = job.revision
  const currentRevision = current.revision
  if (revision !== undefined && currentRevision !== undefined && Number.isInteger(revision) && Number.isInteger(currentRevision)) {
    return revision < currentRevision
  }
  const incomingRun = Number(job.params?.resume_count || 0)
  const currentRun = Number(current.params?.resume_count || 0)
  return incomingRun < currentRun || (
    incomingRun === currentRun && (JOB_RUN_ORDER[job.status] ?? 3) < (JOB_RUN_ORDER[current.status] ?? 3)
  )
}

function isOlderItemUpdate(item: JobItemRecord, current: JobItemRecord | undefined) {
  return item.revision !== undefined && current?.revision !== undefined && item.revision < current.revision
}

function touchJobItems(jobId: number, status = jobItemAccessOrder.get(jobId)) {
  jobItemAccessOrder.delete(jobId)
  jobItemAccessOrder.set(jobId, status)
}

function updateCachedJobStatus(store: JobDetailCache, job: JobRecord, previousJob: JobRecord | undefined) {
  const jid = Number(job.id)
  const hasActiveSlice = jobItemAccessOrder.has(jid)
  if (!hasActiveSlice && !jobItemSliceGenerations.has(jid)) return
  const previous = jobItemAccessOrder.get(jid) ?? previousJob?.status
  if (hasActiveSlice) jobItemAccessOrder.set(jid, job.status)
  if (Number(job.params?.resume_count || 0) > Number(previousJob?.params?.resume_count || 0) ||
      (!isActiveJobStatus(previous) && isActiveJobStatus(job.status))) {
    invalidateJobItemPageSlices(jid)
    pendingItemUpdates?.delete(jid)
    clearLiveProgressForJob(store, jid)
    scheduleJobItemsReload(store, jid)
  }
}

function evictJobItems(store: JobDetailCache, jid: number) {
  delete store.jobItems[jid]
  delete store.jobItemMeta[jid]
  jobItemAccessOrder.delete(jid)
  jobItemIndexMap.delete(jid)
  jobDetailQueries.delete(jid)
  jobDetailInflightQuery.delete(jid)
  invalidateJobItemPageSlices(jid)
  jobItemSliceGenerations.delete(jid)
  detailUpdates.delete(jid)
  detailProgressVersions.delete(jid)
  inflight.delete(`jobDetail:${jid}`)
  pendingItemUpdates?.delete(jid)
  clearTimeout(jobItemsReloadTimers.get(jid))
  jobItemsReloadTimers.delete(jid)
  jobItemsReloadDeadlines.delete(jid)
  clearLiveProgressForJob(store, jid)
}

function trimJobItemsCache(store: JobDetailCache) {
  const inactive = []
  for (const [jid, status] of jobItemAccessOrder) {
    if (!isActiveJobStatus(status) && !jobItemPins.has(jid)) inactive.push(jid)
  }
  for (let i = 0; i < inactive.length - JOB_DETAILS_HISTORY_LIMIT; i++) {
    evictJobItems(store, inactive[i])
  }
}

function indexJobItems(jobId: number, items: JobItemRecord[]) {
  const jid = Number(jobId)
  if (!jid || !Array.isArray(items)) return
  const map = new Map<number, number>()
  for (let i = 0; i < items.length; i++) {
    map.set(items[i].id, i)
  }
  jobItemIndexMap.set(jid, map)
  return map
}

function clearPendingItemUpdates() {
  if (itemUpdateFlushTimer !== null) {
    clearTimeout(itemUpdateFlushTimer)
    itemUpdateFlushTimer = null
  }
  pendingItemUpdates = null
  detailUpdates.clear()
  detailProgressVersions.clear()
  jobItemIndexMap.clear()
  jobDetailInflightQuery.clear()
  abortJobItemSlicePrefetches()
  jobItemSliceGenerations.clear()
  for (const timer of jobItemsReloadTimers.values()) {
    clearTimeout(timer)
  }
  jobItemsReloadTimers.clear()
  jobItemsReloadDeadlines.clear()
}

function flushPendingItemUpdates(store: JobDetailCache) {
  if (itemUpdateFlushTimer !== null) {
    clearTimeout(itemUpdateFlushTimer)
    itemUpdateFlushTimer = null
  }
  if (!pendingItemUpdates || pendingItemUpdates.size === 0) return
  const batchByJob = pendingItemUpdates
  pendingItemUpdates = null
  for (const [jid, updatesById] of batchByJob) {
    const list = store.jobItems[jid]
    if (!Array.isArray(list)) continue
    let idxMap = jobItemIndexMap.get(jid)
    if (!idxMap || idxMap.size !== list.length) {
      idxMap = indexJobItems(jid, list)
    }
    if (!idxMap) continue
    const meta = store.jobItemMeta[jid]
    const isPaginated = Boolean(meta?.paginated)
    const nextList = list.slice()
    let listChanged = false
    let nextCounts: JobStatusCounts | null = null
    let needsFastReload = false
    let needsSoftReload = false
    const affectedStatuses = isPaginated ? new Set<string>() : null

    const adjustStatusCount = (prevStatus: string | undefined, nextStatus: string | undefined) => {
      if (!meta || prevStatus === nextStatus) return
      if (!nextCounts) nextCounts = { ...meta.status_counts }
      if (prevStatus) {
        const dec = Math.max(0, Number(nextCounts[prevStatus] || 0) - 1)
        if (dec > 0) nextCounts[prevStatus] = dec
        else delete nextCounts[prevStatus]
      }
      if (nextStatus) {
        nextCounts[nextStatus] = Number(nextCounts[nextStatus] || 0) + 1
      }
    }

    let removedFromSlice = false
    let membershipChanged = false

    for (const [itemId, item] of updatesById) {
      const idx = idxMap.get(itemId)
      if (idx !== undefined && isOlderItemUpdate(item, nextList[idx])) continue
      if (item.status !== 'downloading' && item.status !== 'remuxing' && item.status !== 'uploading') {
        pendingLiveProgress?.delete(itemId)
        delete store.liveProgress[itemId]
      }
      if (idx !== undefined && idx < nextList.length) {
        const current = nextList[idx]
        const prevStatus = current.status
        const merged = { ...current, ...item }
        nextList[idx] = merged
        listChanged = true
        adjustStatusCount(prevStatus, merged.status)
        if (prevStatus !== merged.status) membershipChanged = true
        if (affectedStatuses) {
          if (prevStatus) affectedStatuses.add(prevStatus)
          if (merged.status) affectedStatuses.add(merged.status)
        }
        if (isPaginated && meta && meta.status !== 'all' && merged.status !== meta.status) {
          removedFromSlice = true
          needsFastReload = true
        }
      } else if (!isPaginated) {
        idxMap.set(itemId, nextList.length)
        nextList.push(item)
        listChanged = true
        adjustStatusCount(undefined, item.status)
      } else if (meta) {
        // Off-page updates may remove a row from a filter we are prefetching.
        membershipChanged = true
        if (affectedStatuses && item.status) affectedStatuses.add(item.status)
        if (
          (meta.status !== 'all' && item.status === meta.status) ||
          (meta.status === 'all' && meta.page === 1 && nextList.length < meta.page_size)
        ) {
          needsFastReload = true
        } else if (jobItemPins.has(jid)) {
          needsSoftReload = true
        }
      }
    }

    if (removedFromSlice && meta) {
      const kept = nextList.filter((row) => row.status === meta.status)
      nextList.length = 0
      nextList.push(...kept)
      indexJobItems(jid, nextList)
    }

    if (membershipChanged && isPaginated) advanceJobItemSliceGeneration(jid)
    if (listChanged) {
      store.jobItems[jid] = markRaw(nextList)
    }
    if (affectedStatuses && affectedStatuses.size > 0) {
      syncCachedJobItemSlices(jid, updatesById, affectedStatuses)
    }
    if (meta && nextCounts) {
      const counts = nextCounts as JobStatusCounts
      const totalAll = Object.values(counts).reduce<number>((sum, n) => sum + Number(n || 0), 0)
      store.jobItemMeta[jid] = {
        ...meta,
        total_all: isPaginated ? Math.max(meta.total_all, totalAll) : nextList.length,
        total: meta.status === 'all'
          ? (isPaginated ? Math.max(meta.total_all, totalAll) : nextList.length)
          : Number(counts[meta.status] || 0),
        status_counts: counts,
      }
    }
    if (isPaginated && store.jobItemMeta[jid] && listChanged) {
      const updatedMeta = store.jobItemMeta[jid]!
      const activeSig = jobDetailQuerySignature({
        page: updatedMeta.page,
        page_size: updatedMeta.page_size,
        status: updatedMeta.status,
      })
      saveJobItemPageSlice(jid, activeSig, store.jobItems[jid] || nextList, updatedMeta)
    }
    if (needsFastReload) {
      scheduleJobItemsReload(store, jid, JOB_ITEMS_RELOAD_DEBOUNCE_MS)
    } else if (needsSoftReload) {
      scheduleJobItemsReload(store, jid, JOB_ITEMS_SOFT_RELOAD_DEBOUNCE_MS)
    }
  }
}

function queueItemUpdate(store: JobDetailCache, item: JobItemRecord) {
  if (!item || item.id == null || item.job_id == null) return
  const jid = Number(item.job_id)
  const idx = jobItemIndexMap.get(jid)?.get(item.id)
  const visible = idx === undefined
    ? (jobItemIndexMap.has(jid) ? undefined : store.jobItems[jid]?.find(row => row.id === item.id))
    : store.jobItems[jid]?.[idx]
  if (isOlderItemUpdate(item, visible) ||
      isOlderItemUpdate(item, pendingItemUpdates?.get(jid)?.get(item.id)) ||
      isOlderItemUpdate(item, detailUpdates.get(jid)?.get(item.id))) return
  const isTerminal = item.status !== 'downloading' && item.status !== 'remuxing' && item.status !== 'uploading'
  const isFinalStatus =
    item.status === 'done' ||
    item.status === 'failed' ||
    item.status === 'skipped' ||
    item.status === 'cancelled'
  if (isTerminal) {
    pendingLiveProgress?.delete(item.id)
    detailProgressVersions.get(jid)?.set(item.id, ++progressVersion)
    if (isFinalStatus) {
      const now = Date.now()
      terminalProgressGuards.delete(item.id)
      terminalProgressGuards.set(item.id, now)
      pruneTerminalGuards(now)
    }
  } else {
    terminalProgressGuards.delete(item.id)
  }
  detailUpdates.get(jid)?.set(item.id, item)
  if (!Array.isArray(store.jobItems[jid])) {
    if (isTerminal) delete store.liveProgress[item.id]
    return
  }
  if (isTerminal && !jobItemIndexMap.get(jid)?.has(item.id)) {
    delete store.liveProgress[item.id]
  }
  if (!pendingItemUpdates) pendingItemUpdates = new Map()
  let jobMap = pendingItemUpdates.get(jid)
  if (!jobMap) {
    jobMap = new Map()
    pendingItemUpdates.set(jid, jobMap)
  }
  jobMap.set(item.id, item)
  if (itemUpdateFlushTimer === null) {
    itemUpdateFlushTimer = setTimeout(() => flushPendingItemUpdates(store), ITEM_UPDATE_FLUSH_MS)
  }
}

function scheduleJobItemsReload(store: JobDetailCache, jobId: number | undefined, delayMs = JOB_ITEMS_RELOAD_DEBOUNCE_MS) {
  const jid = Number(jobId)
  if (!jid || !store.authenticated || (!Array.isArray(store.jobItems[jid]) && !jobItemPins.has(jid))) return
  const targetDeadline = Date.now() + delayMs
  const existingDeadline = jobItemsReloadDeadlines.get(jid)
  if (jobItemsReloadTimers.has(jid)) {
    if (existingDeadline !== undefined && existingDeadline <= targetDeadline) return
    clearTimeout(jobItemsReloadTimers.get(jid))
    jobItemsReloadTimers.delete(jid)
    jobItemsReloadDeadlines.delete(jid)
  }
  const timer = setTimeout(async () => {
    const pending = inflight.get(`jobDetail:${jid}`)
    if (pending) await pending.catch(() => {})
    if (jobItemsReloadTimers.get(jid) !== timer) return
    jobItemsReloadTimers.delete(jid)
    jobItemsReloadDeadlines.delete(jid)
    if (!store.authenticated || (!Array.isArray(store.jobItems[jid]) && !jobItemPins.has(jid))) return
    const query = jobDetailQueries.get(jid) ?? defaultJobDetailQueryFor(store.jobs.find(job => job.id === jid))
    ;(query ? store.loadJobDetail(jid, query) : store.loadJobDetail(jid)).catch(() => {})
  }, delayMs)
  jobItemsReloadTimers.set(jid, timer)
  jobItemsReloadDeadlines.set(jid, targetDeadline)
}

function clearPendingLiveProgress() {
  if (liveProgressFlushTimer !== null) {
    clearTimeout(liveProgressFlushTimer)
    liveProgressFlushTimer = null
  }
  pendingLiveProgress = null
  if (terminalGuardTimer !== null) clearTimeout(terminalGuardTimer)
  terminalGuardTimer = null
  terminalProgressGuards.clear()
}

function clearPendingSchedulerStatus(jobId?: number) {
  if (jobId !== undefined) {
    pendingSchedulerStatus?.delete(jobId)
    if (pendingSchedulerStatus && pendingSchedulerStatus.size === 0) {
      pendingSchedulerStatus = null
      if (schedulerStatusFlushTimer !== null) {
        clearTimeout(schedulerStatusFlushTimer)
        schedulerStatusFlushTimer = null
      }
    }
    return
  }
  if (schedulerStatusFlushTimer !== null) {
    clearTimeout(schedulerStatusFlushTimer)
    schedulerStatusFlushTimer = null
  }
  pendingSchedulerStatus = null
}

function flushPendingSchedulerStatus(store: Pick<AppState, 'schedulerStatus'>) {
  if (schedulerStatusFlushTimer !== null) {
    clearTimeout(schedulerStatusFlushTimer)
    schedulerStatusFlushTimer = null
  }
  if (!pendingSchedulerStatus) return
  const batch = pendingSchedulerStatus
  pendingSchedulerStatus = null
  for (const [jid, payload] of batch) {
    store.schedulerStatus[jid] = payload
  }
}

function queueSchedulerStatus(store: Pick<AppState, 'schedulerStatus'>, jid: number, payload: SchedulerStatus) {
  if (!store.schedulerStatus[jid]) {
    clearPendingSchedulerStatus(jid)
    store.schedulerStatus[jid] = payload
    return
  }
  if (!pendingSchedulerStatus) pendingSchedulerStatus = new Map()
  pendingSchedulerStatus.set(jid, payload)
  if (schedulerStatusFlushTimer === null) {
    schedulerStatusFlushTimer = setTimeout(() => flushPendingSchedulerStatus(store), SCHEDULER_STATUS_FLUSH_MS)
  }
}

function clearLiveProgressForJob(store: Pick<AppState, 'liveProgress'>, jobId: number) {
  const jid = Number(jobId)
  if (!jid) return
  if (pendingLiveProgress) {
    for (const [itemId, payload] of pendingLiveProgress) {
      if (Number(payload?.job_id) === jid) {
        pendingLiveProgress.delete(itemId)
      }
    }
  }
  for (const [itemId, payload] of Object.entries(store.liveProgress || {})) {
    if (Number(payload?.job_id) === jid) {
      delete store.liveProgress[itemId]
    }
  }
}

function flushPendingLiveProgress(store: Pick<AppState, 'liveProgress'>) {
  if (liveProgressFlushTimer !== null) {
    clearTimeout(liveProgressFlushTimer)
    liveProgressFlushTimer = null
  }
  if (!pendingLiveProgress) return
  const batch = pendingLiveProgress
  pendingLiveProgress = null
  for (const [itemId, payload] of batch) {
    store.liveProgress[itemId] = payload
  }
}

function clearSingleLiveProgress(store: Pick<AppState, 'liveProgress'>, jobId: number, itemId: number) {
  if (!itemId) return
  pendingLiveProgress?.delete(itemId)
  delete store.liveProgress[itemId]
  if (jobId > 0) {
    detailProgressVersions.get(jobId)?.set(itemId, ++progressVersion)
  }
}

function isTerminalProgressGuarded(itemId: number): boolean {
  const guardedAt = terminalProgressGuards.get(itemId)
  if (guardedAt === undefined) return false
  if (Date.now() - guardedAt < TERMINAL_PROGRESS_GUARD_MS) {
    return true
  }
  terminalProgressGuards.delete(itemId)
  return false
}

function queueLiveProgress(store: Pick<AppState, 'liveProgress'>, payload: LiveProgressEntry) {
  if (!payload || payload.item_id == null) return
  if (isTerminalProgressGuarded(payload.item_id)) return
  detailProgressVersions.get(payload.job_id)?.set(payload.item_id, ++progressVersion)
  if (!pendingLiveProgress) pendingLiveProgress = new Map()
  pendingLiveProgress.set(payload.item_id, payload)
  if (liveProgressFlushTimer === null) {
    liveProgressFlushTimer = setTimeout(() => flushPendingLiveProgress(store), LIVE_PROGRESS_FLUSH_MS)
  }
}

function cancelScheduledPersist() {
  if (persistTimer !== null) {
    clearTimeout(persistTimer)
    persistTimer = null
  }
  if (persistIdleId !== null && typeof window !== 'undefined' && typeof window.cancelIdleCallback === 'function') {
    window.cancelIdleCallback(persistIdleId)
  }
  persistIdleId = null
  pendingPersist = null
}

function clearSessionCache() {
  lastSnapshot = null
  cancelScheduledPersist()
  if (typeof window === 'undefined') return
  try {
    window.sessionStorage.removeItem(SESSION_CACHE_KEY)
  } catch {}
}

function flushScheduledPersist() {
  const store = pendingPersist
  cancelScheduledPersist()
  if (!store?.authenticated || store._cacheSuspended || typeof window === 'undefined') return
  if (readLogoutTimestamp() > store._logoutTimestamp) {
    clearSessionCache()
    return
  }
  try {
    const { raw, payload } = serializeSessionCache(store, window.location?.pathname || '/')
    if (payload === lastSnapshot) return
    window.sessionStorage.setItem(SESSION_CACHE_KEY, raw)
    lastSnapshot = payload
  } catch {}
}

function schedulePersistSessionCache(store: AppState) {
  if (!store.authenticated || store._cacheSuspended || typeof window === 'undefined') return
  if (persistWindow !== window && typeof window.addEventListener === 'function') {
    persistWindow?.removeEventListener('pagehide', flushScheduledPersist)
    window.addEventListener('pagehide', flushScheduledPersist)
    persistWindow = window
  }
  pendingPersist = store
  if (persistTimer === null && persistIdleId === null) {
    persistTimer = setTimeout(() => {
      persistTimer = null
      if (typeof window !== 'undefined' && typeof window.requestIdleCallback === 'function') {
        persistIdleId = window.requestIdleCallback(() => {
          persistIdleId = null
          flushScheduledPersist()
        }, { timeout: 1500 })
      } else {
        flushScheduledPersist()
      }
    }, SESSION_PERSIST_MS)
  }
}

function resetInflight() {
  sessionEpoch += 1
  inflight.clear()
}

function getInflight<K extends keyof RequestResults>(key: K) {
  // Each request key is written through runRequest with its corresponding result.
  return inflight.get(key) as Promise<RequestResults[K]> | undefined
}

function runRequest<K extends keyof RequestResults, T extends RequestResults[K]>(key: K, fn: RequestHandler<T>): Promise<T> {
  const epoch = sessionEpoch
  const isLatest = () => epoch === sessionEpoch && inflight.get(key) === p
  const p = Promise.resolve()
    .then(() => fn({ isLatest }))
    .finally(() => {
      if (inflight.get(key) === p) {
        inflight.delete(key)
      }
    })
  inflight.set(key, p)
  return p
}

function ensureRequest<K extends keyof RequestResults>(
  key: K,
  isLoaded: () => boolean,
  fn: RequestHandler<RequestResults[K]>,
): Promise<RequestResults[K] | void> {
  if (isLoaded()) return Promise.resolve()
  const existing = getInflight(key)
  if (existing) return existing
  return runRequest(key, fn)
}

export const useAppStore = defineStore('app', {
  state: (): AppState => {
    const cached = readSessionCache()
    const hasCache = cached !== null
    return {
      authChecked: false,
      hydratedFromCache: hasCache,
      authenticated: hasCache,
      _cacheSuspended: false,
      _logoutTimestamp: readLogoutTimestamp(),
      wsConnected: hasCache,
      overview: cached?.overview ?? null,
      overviewLoaded: Boolean(cached?.overview),
      jobs: hasCache && Array.isArray(cached.jobs) ? cached.jobs : [],
      jobsLoaded: Boolean(hasCache && Array.isArray(cached.jobs)),
      jobsLoadedAt: 0,
      jobsLimit: readListPreference('jobs', JOB_LIMITS),
      jobsFetchedLimit: Array.isArray(cached?.jobs) ? Number(cached.jobsFetchedLimit || 0) : 0,
      _jobsRequestedLimit: 0,
      tempFiles: hasCache && Array.isArray(cached.tempFiles) ? cached.tempFiles : [],
      tempFilesLoaded: Boolean(hasCache && Array.isArray(cached.tempFiles)),
      tempFilesLoadedAt: 0,
      targetsCache: hasCache && Array.isArray(cached.targetsCache) ? cached.targetsCache : null,
      subscriptionsCache: {},
      subscriptionsLastSource: '',
      subscriptionsVersion: { pornhub: 0, xhamster: 0 },
      targetsLoadedAt: 0,
      targetsMutationVersion: 0,
      settingsCache: hasCache && cached.settingsCache ? cached.settingsCache : null,
      settingsLoadedAt: 0,
      settingsVersion: 0,
      rcloneRemotesCache:
        hasCache && Array.isArray(cached.rcloneRemotesCache) ? cached.rcloneRemotesCache : null,
      historyCache: hasCache && cached.historyCache ? cached.historyCache : null,
      historyViewCache: hasCache && cached.historyViewCache ? cached.historyViewCache : null,
      historyLoadedAt: 0,
      historyRevision: 0,
      historyAppliedRevision: 0,
      historyDirty: false,
      historyPageSize: readListPreference('history', HISTORY_PAGE_SIZES),
      jobItems: {},
      jobItemMeta: {},
      liveProgress: {},
      schedulerStatus: {},
      scanStatus: {},
      cancellingJobIds: cached?.overview?.cancelling_job_id
        ? {
            [cached.overview.cancelling_job_id]:
              cached.overview.current_job?.id === cached.overview.cancelling_job_id &&
              isActiveJobStatus(cached.overview.current_job.status)
                ? Number(cached.overview.current_job.params?.resume_count || 0)
                : null,
          }
        : {},
      logs: hasCache && Array.isArray(cached.logs) ? cached.logs : [],
      logsLoaded: Boolean(hasCache && Array.isArray(cached.logs)),
      logWatermark: null,
      _wsClient: null,
      _wsOpenedOnce: false,
      _wsDisconnectedOnce: false,
      _wsGraceTimer: null,
      _resyncTimer: null,
      _overviewTimer: null,
      _overviewRequestedAt: 0,
      _overviewStaleRetry: false,
      _historyRefreshTimer: null,
      _historyTrailingRefresh: false,
      _targetsResyncTimer: null,
    }
  },

  getters: {
    isJobCancelling: (state) => (jobId?: number | null): boolean =>
      jobId != null && state.cancellingJobIds[jobId] !== undefined,

    accountUsername(state): string {
      return String(
        state.settingsCache?.ph_logged_in_username ||
        state.overview?.account?.username ||
        state.settingsCache?.ph_username ||
        ''
      ).trim()
    },
    xhAccountUsername(state): string {
      return String(
        state.settingsCache?.xh_logged_in_username ||
        state.overview?.xh_cookie?.username ||
        ''
      ).trim()
    },
    accountAvatarUrl(state): string {
      if (state.settingsCache && typeof state.settingsCache.account_avatar_version === 'string') {
        return state.settingsCache.account_avatar_version
          ? `/api/settings/avatar?v=${state.settingsCache.account_avatar_version}`
          : ''
      }
      return String(state.overview?.account?.avatar_url || '')
    },
  },

  actions: {
    hasRouteCache(routeName: RouteName): boolean {
      if (!this.overviewLoaded) return false
      if (routeName === 'download') {
        return this.tempFilesLoaded && this.jobsLoaded && this.targetsCache !== null
      }
      if (routeName === 'jobs') {
        return this.jobsLoaded && this.jobsFetchedLimit >= this.jobsLimit && this.targetsCache !== null
      }
      if (routeName === 'targets') {
        return this.targetsCache !== null && this.settingsCache !== null
      }
      if (routeName === 'history') {
        return !this.historyDirty && this.historyCache !== null &&
          Number(this.historyCache.page_size || 30) === this.historyPageSize
      }
      if (routeName === 'logs') {
        return this.logsLoaded
      }
      if (routeName === 'settings') {
        return this.settingsCache !== null
      }
      return true
    },

    persistCache() {
      schedulePersistSessionCache(this)
    },

    setJobsLimit(value: string | number | null): boolean {
      const limit = Number(value)
      if (!JOB_LIMITS.includes(limit)) return false
      this.jobsLimit = limit
      saveListPreference('jobs', limit)
      this.persistCache()
      return true
    },

    setHistoryPageSize(value: string | number | null): boolean {
      const size = Number(value)
      if (!HISTORY_PAGE_SIZES.includes(size)) return false
      this.historyPageSize = size
      if (this.historyViewCache && this.historyViewCache.page_size !== size) {
        this.historyViewCache = null
      }
      saveListPreference('history', size)
      return true
    },

    defaultHistoryFilters(): VideoFilters {
      return { ...DEFAULT_HISTORY_FILTERS, page_size: this.historyPageSize }
    },

    notify(message: string | undefined, type: NoticeType = 'info') {
      if (!message) return
      if (type === 'success') toast.success(String(message))
      else if (type === 'error') toast.error(String(message))
      else if (type === 'warning') toast.warning(String(message))
      else toast(String(message))
    },

    async checkAuth(initialRouteName: RouteName = null, filteredHistory = false, deferPrefetch = false): Promise<boolean> {
      const epoch = sessionEpoch
      let authenticated = false
      try {
        const res = await api.me()
        authenticated = Boolean(res?.authenticated)
      } catch {}
      if (epoch !== sessionEpoch || this.handleCrossTabLogout(readLogoutTimestamp())) return false
      this.authenticated = authenticated
      this.authChecked = true
      this.hydratedFromCache = false
      if (this.authenticated) {
        this.startRealtime()
        if (initialRouteName) {
          await this.ensureRouteData(initialRouteName, filteredHistory)
        } else {
          await this.ensureOverview()
        }
        this.persistCache()
        if (!deferPrefetch) this.prefetchAll(filteredHistory)
      } else {
        this._resetSessionState()
      }
      return this.authenticated
    },

    revalidateSession(routeName: RouteName = null, filteredHistory = false): Promise<boolean> {
      const existing = getInflight('revalidate')
      if (existing) return existing
      return runRequest('revalidate', async ({ isLatest }) => {
        let ok = false
        try {
          const res = await api.me()
          ok = Boolean(res?.authenticated)
        } catch {
          ok = false
        }
        if (!isLatest() || this.handleCrossTabLogout(readLogoutTimestamp())) return false
        this.authChecked = true
        if (!ok) {
          this.handleUnauthorized()
          return false
        }
        this.authenticated = true
        this.startRealtime()
        const tasks: Promise<unknown>[] = [this.refreshOverview()]
        if (routeName === 'download') {
          tasks.push(this.refreshTempFiles(), this.refreshJobs(), this.refreshTargets())
        } else if (routeName === 'jobs') {
          tasks.push(this.refreshJobs(), this.refreshTargets())
        } else if (routeName === 'targets') {
          tasks.push(this.refreshTargets(), this.refreshSettings())
        } else if (routeName === 'history' && !filteredHistory) {
          tasks.push(this.refreshHistory())
        } else if (routeName === 'logs') {
          tasks.push(this.refreshLogs())
        } else if (routeName === 'settings') {
          tasks.push(this.refreshSettings(), this.refreshRcloneRemotes())
        }
        await Promise.allSettled(tasks)
        if (!isLatest()) return this.authenticated
        this.hydratedFromCache = false
        if (
          (routeName === 'download' || routeName === 'jobs') &&
          this.overview?.current_job?.id
        ) {
          const curJob = this.overview.current_job
          const query = jobDetailQueries.get(curJob.id) ?? defaultJobDetailQueryFor(curJob)
          ;(query ? this.loadJobDetail(curJob.id, query) : this.loadJobDetail(curJob.id)).catch(() => {})
        }
        this.persistCache()
        this.prefetchAll(filteredHistory)
        return true
      })
    },

    async login(password: string): Promise<void> {
      await api.login(password)
      this._cacheSuspended = false
      this._logoutTimestamp = readLogoutTimestamp()
      this.authenticated = true
      this.authChecked = true
      this.hydratedFromCache = false
      this.startRealtime()
      await this.refreshOverview()
      this.persistCache()
      this.prefetchAll()
    },

    _resetSessionState() {
      this._overviewRequestedAt = 0
      this._overviewStaleRetry = false
      clearTimeout(this._resyncTimer ?? undefined)
      this._resyncTimer = null
      if (this._overviewTimer) {
        clearTimeout(this._overviewTimer)
        this._overviewTimer = null
      }
      if (this._historyRefreshTimer !== null) {
        clearTimeout(this._historyRefreshTimer)
        this._historyRefreshTimer = null
      }
      this._historyTrailingRefresh = false
      if (this._targetsResyncTimer !== null) {
        clearTimeout(this._targetsResyncTimer)
        this._targetsResyncTimer = null
      }
      clearPendingLiveProgress()
      clearPendingSchedulerStatus()
      clearPendingItemUpdates()
      jobItemAccessOrder.clear()
      jobItemPins.clear()
      jobDetailQueries.clear()
      jobDetailInflightQuery.clear()
      jobItemPageCache.clear()
      for (const key of [...inflight.keys()]) {
        if (typeof key === 'string' && key.startsWith('subscriptions:')) inflight.delete(key)
      }
      deletedJobVersions.clear()
      clearSessionCache()
      this.hydratedFromCache = false
      this.authenticated = false
      this.overview = null
      this.overviewLoaded = false
      this.jobs = []
      this.jobsLoaded = false
      this.jobsLoadedAt = 0
      this.jobsFetchedLimit = 0
      this._jobsRequestedLimit = 0
      this.tempFiles = []
      this.tempFilesLoaded = false
      this.tempFilesLoadedAt = 0
      this.targetsCache = null
      this.subscriptionsCache = {}
      this.subscriptionsLastSource = ''
      this.subscriptionsVersion = {
        pornhub: Number(this.subscriptionsVersion.pornhub || 0) + 1,
        xhamster: Number(this.subscriptionsVersion.xhamster || 0) + 1,
      }
      this.targetsLoadedAt = 0
      this.targetsMutationVersion++
      this.settingsCache = null
      this.settingsLoadedAt = 0
      this.rcloneRemotesCache = null
      this.historyCache = null
      this.historyViewCache = null
      this.historyLoadedAt = 0
      this.historyAppliedRevision = 0
      this.historyDirty = false
      invalidateHistoryCaches()
      this.jobItems = {}
      this.jobItemMeta = {}
      this.liveProgress = {}
      this.schedulerStatus = {}
      this.scanStatus = {}
      this.cancellingJobIds = {}
      this.logs = []
      this.logsLoaded = false
      this.logWatermark = null
    },

    async logout(beforeClear?: (finish: () => void) => Promise<void> | void) {
      this._cacheSuspended = true
      clearSessionCache()
      const result = await api.logout()
      if (result?.authenticated !== false) throw new Error('服务端未确认退出登录')
      if (!beforeClear) {
        this.handleUnauthorized()
        this._logoutTimestamp = broadcastSessionLogout()
        return
      }
      this.stopRealtime()
      resetInflight()
      this._logoutTimestamp = broadcastSessionLogout()
      let cleared = false
      const finish = () => {
        if (cleared) return
        cleared = true
        this._resetSessionState()
        this.authChecked = true
      }
      try {
        await beforeClear(finish)
      } finally {
        finish()
      }
    },

    handleCrossTabLogout(timestamp: number): boolean {
      if (!Number.isSafeInteger(timestamp) || timestamp <= this._logoutTimestamp) return false
      this._logoutTimestamp = timestamp
      this.handleUnauthorized()
      return true
    },

    handleUnauthorized() {
      this.stopRealtime()
      resetInflight()
      this._resetSessionState()
      this.authChecked = true
    },

    _scheduleOverviewRefresh(delayMs = 350) {
      if (!this.authenticated || this._overviewTimer) return
      this._overviewTimer = setTimeout(() => {
        this._overviewTimer = null
        if (this.authenticated) this.refreshOverview()
      }, delayMs)
    },

    _clearJobTelemetry(jobId: number) {
      clearLiveProgressForJob(this, jobId)
      clearPendingSchedulerStatus(jobId)
      delete this.schedulerStatus[jobId]
      delete this.scanStatus[jobId]
    },

    _hasNewerActiveRun(job: JobRecord) {
      const jid = Number(job.id)
      const run = Number(job.params?.resume_count || 0)
      const stored = this.jobs.find(item => Number(item.id) === jid)
      if (stored && isActiveJobStatus(stored.status) && Number(stored.params?.resume_count || 0) > run) {
        return true
      }
      const current = this.overview?.current_job
      return Boolean(
        current &&
        Number(current.id) === jid &&
        isActiveJobStatus(current.status) &&
        Number(current.params?.resume_count || 0) > run
      )
    },

    _clearTerminalJobTelemetry(job: JobRecord) {
      if (!job || isActiveJobStatus(job.status)) return
      const jid = Number(job.id)
      if (!jid || this._hasNewerActiveRun(job)) return
      this._clearJobTelemetry(jid)
    },

    _clearPreviousCancellation(job: JobRecord) {
      const run = this.cancellingJobIds[job.id]
      if (run === undefined) return
      const jobRun = Number(job.params?.resume_count || 0)
      if (run === null) {
        if (isActiveJobStatus(job.status)) {
          this.cancellingJobIds[job.id] = jobRun
        }
        return
      }
      if (jobRun > run) {
        this.clearJobCancelling(job.id)
      }
    },

    markJobCancelling(jobId: number, confirmed = false, run?: number | null) {
      const existingJob = this.jobs.find(job => job.id === jobId)
      const current = this.overview?.current_job?.id === jobId ? this.overview.current_job : undefined
      const knownRuns: number[] = []
      if (typeof run === 'number') knownRuns.push(run)
      if (typeof this.cancellingJobIds[jobId] === 'number') knownRuns.push(this.cancellingJobIds[jobId] as number)
      if (existingJob && isActiveJobStatus(existingJob.status)) {
        knownRuns.push(Number(existingJob.params?.resume_count || 0))
      }
      if (current && isActiveJobStatus(current.status)) {
        knownRuns.push(Number(current.params?.resume_count || 0))
      }
      this.cancellingJobIds[jobId] = knownRuns.length > 0 ? Math.max(...knownRuns) : null
      this._clearJobTelemetry(jobId)
      // A reload should restore the server's state even if the original request failed in flight.
      if (confirmed && this.overview?.current_job?.id === jobId && this.overview.cancelling_job_id !== jobId) {
        this.overview = { ...this.overview, cancelling_job_id: jobId }
        this.persistCache()
      }
    },

    clearJobCancelling(jobId: number) {
      delete this.cancellingJobIds[jobId]
      if (this.overview?.cancelling_job_id === jobId) {
        this.overview = { ...this.overview, cancelling_job_id: null }
        this.persistCache()
      }
    },

    _applyOverview(data: OverviewResponse) {
      const previousJobId = this.overview?.current_job?.id
      const incomingJob = data.current_job
      let next: OverviewResponse = data
      let staleJob = false
      if (incomingJob) {
        const latest = this.jobs.find(job => job.id === incomingJob.id)
        if (latest && isOlderJobUpdate(incomingJob, latest)) {
          // The overview response was produced before a newer REST/WS job snapshot.
          // Only drop the stale task overlay; the rest of the overview stays usable.
          staleJob = true
          const latestActive = isActiveJobStatus(latest.status)
          next = {
            ...data,
            current_job: latestActive ? latest : null,
            running: latestActive,
            cancelling_job_id: data.cancelling_job_id === incomingJob.id ? null : data.cancelling_job_id,
          }
          if (latestActive) this._clearPreviousCancellation(latest)
        } else {
          this._clearPreviousCancellation(incomingJob)
        }
      }
      if (next.cancelling_job_id != null) {
        const nextJob = next.current_job
        const cancellingRun =
          nextJob?.id === next.cancelling_job_id && isActiveJobStatus(nextJob.status)
            ? Number(nextJob.params?.resume_count || 0)
            : null
        this.markJobCancelling(next.cancelling_job_id, true, cancellingRun)
      }
      const cancellingId = next.current_job?.id
      this.overview = next.running && cancellingId != null && this.overview?.cancelling_job_id === cancellingId
        ? { ...next, cancelling_job_id: cancellingId }
        : next
      this.overviewLoaded = true
      if (staleJob) {
        if (!this._overviewStaleRetry) {
          this._overviewStaleRetry = true
          this._scheduleOverviewRefresh(OVERVIEW_STALE_RETRY_MS)
        }
      } else {
        this._overviewStaleRetry = false
      }
      this.persistCache()
      const effectiveJobId = this.overview.current_job?.id
      if (previousJobId !== effectiveJobId && this.isJobCancelling(previousJobId)) void this.refreshJobs()
    },

    _clearFinishedJobState(jobId: number) {
      const jid = Number(jobId)
      const storedRun = Number(this.jobs.find(job => job.id === jid)?.params?.resume_count || 0)
      const overviewJob = this.overview?.current_job?.id === jid ? this.overview.current_job : undefined
      if (overviewJob && isActiveJobStatus(overviewJob.status) &&
          Number(overviewJob.params?.resume_count || 0) > storedRun) {
        return false
      }
      this._clearJobTelemetry(jid)
      this.clearJobCancelling(jobId)
      if (this.overview?.current_job?.id !== jobId) return false
      this.overview = { ...this.overview, running: false, current_job: null, cancelling_job_id: null }
      this.persistCache()
      if (this._overviewTimer !== null) {
        clearTimeout(this._overviewTimer)
        this._overviewTimer = null
      }
      void this.refreshOverview()
      return true
    },

    getCachedSubscriptions(username = '', site: SiteKey = 'pornhub'): SubscriptionsCacheEntry | null {
      const normSite = normalizeSubscriptionSite(site)
      const source =
        normSite === 'xhamster'
          ? 'self'
          : (username.trim() || this.settingsCache?.ph_logged_in_username || this.subscriptionsLastSource)
      const cacheKey = normSite === 'xhamster' ? 'xhamster:self' : source.toLowerCase()
      const entry = this.subscriptionsCache[cacheKey]
      const fresh = entry && Date.now() - entry.fetchedAt < SUBSCRIPTIONS_CACHE_TTL_MS
      if (!fresh || !Array.isArray(entry.subscriptions)) return null
      // Older subscription entries predate avatar_url or xHamster bound_username and need one fresh pull.
      if (!entry.subscriptions.every((sub) => typeof sub?.avatar_url === 'string')) return null
      if (normSite === 'xhamster' && !entry.subscriptions.every((sub) => typeof sub?.bound_username === 'string')) {
        return null
      }
      return entry
    },

    clearSubscriptionsCache(site?: SiteKey) {
      const sites: SiteKey[] = site ? [normalizeSubscriptionSite(site)] : ['pornhub', 'xhamster']
      for (const targetSite of sites) {
        this.subscriptionsVersion = {
          ...this.subscriptionsVersion,
          [targetSite]: Number(this.subscriptionsVersion[targetSite] || 0) + 1,
        }
      }
      if (!site) {
        this.subscriptionsCache = {}
        this.subscriptionsLastSource = ''
      } else {
        const targetSite = sites[0]
        const next: Record<string, SubscriptionsCacheEntry> = {}
        for (const [key, entry] of Object.entries(this.subscriptionsCache)) {
          if (normalizeSubscriptionSite(entry?.site) !== targetSite) next[key] = entry
        }
        this.subscriptionsCache = next
        if (targetSite === 'pornhub') this.subscriptionsLastSource = ''
      }
      // In-flight requests for the invalidated sites must not be reused by later callers.
      for (const key of [...inflight.keys()]) {
        if (typeof key !== 'string' || !key.startsWith('subscriptions:')) continue
        const keySite = key.split(':')[1]
        if (sites.includes(normalizeSubscriptionSite(keySite))) inflight.delete(key)
      }
      this.persistCache()
    },

    removeCachedSubscription(site: SiteKey, type: string, username: string) {
      const targetSite = normalizeSubscriptionSite(site)
      const normType = String(type || '').trim().toLowerCase()
      const normUser = String(username || '').trim().toLowerCase()
      if (!normUser) return
      let changed = false
      const next: Record<string, SubscriptionsCacheEntry> = {}
      for (const [key, entry] of Object.entries(this.subscriptionsCache)) {
        if (normalizeSubscriptionSite(entry?.site) !== targetSite || !Array.isArray(entry.subscriptions)) {
          next[key] = entry
          continue
        }
        const filtered = entry.subscriptions.filter((sub) => {
          const sameUser = String(sub?.username || '').trim().toLowerCase() === normUser
          const sameType = !normType || String(sub?.type || '').trim().toLowerCase() === normType
          return !(sameUser && sameType)
        })
        if (filtered.length !== entry.subscriptions.length) {
          changed = true
          next[key] = { ...entry, subscriptions: filtered }
        } else {
          next[key] = entry
        }
      }
      if (changed) {
        this.subscriptionsCache = next
        this.persistCache()
      }
    },

    async loadSubscriptions(username = '', force = false, site: SiteKey = 'pornhub', signal?: AbortSignal): Promise<SubscriptionsResult> {
      const normSite = normalizeSubscriptionSite(site)
      if (normSite === 'pornhub' && !username.trim() && this.settingsCache === null) await this.ensureSettings()
      signal?.throwIfAborted()
      const source =
        normSite === 'xhamster'
          ? ''
          : (username.trim() || this.settingsCache?.ph_logged_in_username || this.subscriptionsLastSource)
      const cached = this.getCachedSubscriptions(source, normSite)
      if (cached && !force) return { ...cached, fromCache: true }
      const cacheKey = normSite === 'xhamster' ? 'xhamster:self' : source.toLowerCase()
      const key = `subscriptions:${normSite}:${cacheKey}` as const
      const existing = getInflight(key)
      if (existing && !signal) return existing
      const version = Number(this.subscriptionsVersion[normSite] || 0)
      return runRequest(key, async ({ isLatest }) => {
        const res = await api.subscriptions(source, normSite, signal)
        signal?.throwIfAborted()
        const entry: SubscriptionsCacheEntry = {
          site: normSite,
          username: res.username || source,
          subscriptions: res.subscriptions || [],
          complete: res.complete,
          warning: res.warning,
          fetchedAt: Date.now(),
        }
        if (isLatest() && version === Number(this.subscriptionsVersion[normSite] || 0) && res.complete !== false) {
          const storeKey = normSite === 'xhamster' ? 'xhamster:self' : entry.username.toLowerCase()
          const cache = { ...this.subscriptionsCache, [storeKey]: entry }
          this.subscriptionsCache = Object.fromEntries(Object.entries(cache)
            .filter(([, value]) => Date.now() - value.fetchedAt < SUBSCRIPTIONS_CACHE_TTL_MS)
            .sort((a, b) => b[1].fetchedAt - a[1].fetchedAt).slice(0, 4))
          if (normSite === 'pornhub') {
            this.subscriptionsLastSource = entry.username
          }
          this.persistCache()
        }
        return { ...entry, fromCache: false }
      })
    },

    async refreshOverview(): Promise<OverviewResponse | null> {
      if (!this.authenticated) return null
      return runRequest('overview', async ({ isLatest }) => {
        this._overviewRequestedAt = Date.now()
        try {
          const data = await api.overview()
          if (isLatest()) {
            this._applyOverview(data)
          }
          return data
        } catch {
          if (isLatest()) {
            this.overviewLoaded = true
            this._overviewStaleRetry = false
          }
          return null
        }
      })
    },

    ensureOverview() {
      if (!this.authenticated) return Promise.resolve()
      return ensureRequest('overview', () => this.overviewLoaded, async ({ isLatest }) => {
        this._overviewRequestedAt = Date.now()
        try {
          const data = await api.overview()
          if (isLatest()) {
            this._applyOverview(data)
          }
        } catch {
          if (isLatest()) {
            this.overviewLoaded = true
            this._overviewStaleRetry = false
          }
        }
      })
    },

    async refreshJobs(limit?: number, force = false): Promise<JobRecord[]> {
      if (limit === undefined) limit = this.jobsLimit
      if (!this.authenticated) return []
      limit = Math.max(1, Math.min(200, Math.trunc(Number(limit)) || this.jobsLimit))
      const existing = getInflight('jobs')
      if (!force && existing && this._jobsRequestedLimit === limit) return existing
      this._jobsRequestedLimit = limit
      return runRequest('jobs', async ({ isLatest }) => {
        try {
          const before = new Map(this.jobs.map((job) => [job.id, job]))
          const version = deletionVersion
          const res = await api.listJobs(limit)
          const items = (res.items || []).filter((job) => (deletedJobVersions.get(job.id) ?? 0) <= version)
          if (isLatest()) {
            const current = new Map(this.jobs.map((job) => [job.id, job]))
            const merged = new Map(items.map((job) => {
              const latest = current.get(job.id)
              return [job.id, latest && isOlderJobUpdate(job, latest) ? latest : job]
            }))
            for (const job of current.values()) {
              if (!merged.has(job.id) && before.get(job.id) !== job) merged.set(job.id, job)
            }
            this.jobs = [...merged.values()].sort(compareJobListOrder).slice(0, limit)
            for (const job of this.jobs) {
              this._clearPreviousCancellation(job)
              updateCachedJobStatus(this, job, current.get(job.id))
              if (!isActiveJobStatus(job.status)) {
                this._clearTerminalJobTelemetry(job)
                if (this.isJobCancelling(job.id) || this.overview?.current_job?.id === job.id) {
                  this._clearFinishedJobState(job.id)
                }
              }
            }
            trimJobItemsCache(this)
            this.jobsLoaded = true
            this.jobsLoadedAt = Date.now()
            this.jobsFetchedLimit = limit
            for (const [id, deletedAt] of deletedJobVersions) {
              if (deletedAt <= version) deletedJobVersions.delete(id)
            }
            this.persistCache()
          }
          return items
        } catch {
          if (isLatest()) {
            this.jobsLoaded = true
          }
          return this.jobs
        }
      })
    },

    async ensureJobs(limit?: number): Promise<JobRecord[] | void> {
      if (limit === undefined) limit = this.jobsLimit
      if (!this.authenticated) return
      if (this.jobsLoadedAt > 0 && this.jobsFetchedLimit >= limit) return this.jobs
      const existing = getInflight('jobs')
      let pending: Promise<JobRecord[]> =
        existing && this._jobsRequestedLimit >= limit ? existing : this.refreshJobs(limit)
      let result = await pending
      while ((this.jobsLoadedAt === 0 || this.jobsFetchedLimit < limit) && this.authenticated) {
        const next = getInflight('jobs')
        if (!next || next === pending) break
        pending = next
        result = await pending
      }
      return result
    },

    async refreshTempFiles(): Promise<TempFileEntry[]> {
      if (!this.authenticated) return []
      return runRequest('tempFiles', async ({ isLatest }) => {
        try {
          const res = await api.listTempFiles()
          const items = res.items || []
          if (isLatest()) {
            this.tempFiles = items
            this.tempFilesLoaded = true
            this.tempFilesLoadedAt = Date.now()
            this.persistCache()
          }
          return items
        } catch {
          if (isLatest()) {
            this.tempFilesLoaded = true
          }
          return this.tempFiles
        }
      })
    },

    ensureTempFiles() {
      if (!this.authenticated) return Promise.resolve()
      return ensureRequest('tempFiles', () => this.tempFilesLoaded, async ({ isLatest }) => {
        try {
          const res = await api.listTempFiles()
          if (isLatest()) {
            this.tempFiles = res.items || []
            this.tempFilesLoaded = true
            this.tempFilesLoadedAt = Date.now()
            this.persistCache()
          }
        } catch {
          if (isLatest()) {
            this.tempFilesLoaded = true
          }
        }
      })
    },

    markTargetsMutated() {
      this.targetsMutationVersion++
    },

    _scheduleTargetsResync() {
      if (this._targetsResyncTimer !== null) return
      this._targetsResyncTimer = setTimeout(() => {
        this._targetsResyncTimer = null
        if (!this.authenticated || getInflight('targets')) return
        void this.refreshTargets().catch(() => {})
      }, TARGETS_RESYNC_COMPENSATION_MS)
    },

    setTargetsCache(items: TargetRecord[]) {
      if (!Array.isArray(items)) return
      this.targetsCache = [...items]
      this.targetsLoadedAt = Date.now()
      this.targetsMutationVersion++
      this.persistCache()
    },

    async refreshTargets(): Promise<TargetRecord[]> {
      if (!this.authenticated) return []
      const startVersion = this.targetsMutationVersion
      return runRequest('targets', async ({ isLatest }) => {
        const res = await api.listTargets()
        const items = res.items || []
        if (isLatest()) {
          if (this.targetsMutationVersion === startVersion) this.setTargetsCache(items)
          else this._scheduleTargetsResync()
        }
        return items
      })
    },

    ensureTargets() {
      if (!this.authenticated) return Promise.resolve()
      const startVersion = this.targetsMutationVersion
      return ensureRequest('targets', () => this.targetsCache !== null, async ({ isLatest }) => {
        try {
          const res = await api.listTargets()
          if (isLatest()) {
            if (this.targetsMutationVersion === startVersion) this.setTargetsCache(res.items || [])
            else this._scheduleTargetsResync()
          }
        } catch {}
      })
    },

    setSettingsCache(settings: RuntimeSettings) {
      if (!settings) return
      if (this.settingsCache) {
        if (settings.ph_logged_in_username !== this.settingsCache.ph_logged_in_username) {
          this.clearSubscriptionsCache('pornhub')
        }
        if (settings.xh_logged_in_username !== this.settingsCache.xh_logged_in_username) {
          this.clearSubscriptionsCache('xhamster')
        }
      }
      this.settingsVersion++
      this.settingsCache = { ...settings }
      this.settingsLoadedAt = Date.now()
      if (this.overview) {
        this.overview = {
          ...this.overview,
          account: {
            username: (settings.ph_logged_in_username || settings.ph_username || this.overview.account?.username || '').trim(),
            avatar_url: settings.account_avatar_version
              ? `/api/settings/avatar?v=${settings.account_avatar_version}`
              : '',
          },
        }
      }
      this.persistCache()
    },

    async uploadAccountAvatar(dataUrl: string) {
      const res = await api.uploadAccountAvatar(dataUrl)
      if (res?.settings) {
        this.setSettingsCache(res.settings)
      } else if (this.overview) {
        this.overview = {
          ...this.overview,
          account: {
            ...(this.overview.account || {}),
            avatar_url: res?.avatar_url || '',
          },
        }
        this.persistCache()
      }
      return res
    },

    async removeAccountAvatar() {
      const res = await api.deleteAccountAvatar()
      if (res?.settings) {
        this.setSettingsCache(res.settings)
      } else if (this.overview) {
        this.overview = {
          ...this.overview,
          account: {
            ...(this.overview.account || {}),
            avatar_url: '',
          },
        }
        this.persistCache()
      }
      return res
    },

    async refreshSettings(): Promise<RuntimeSettings | null> {
      if (!this.authenticated) return null
      const version = this.settingsVersion
      return runRequest('settings', async ({ isLatest }) => {
        const res = await api.getSettings()
        const settings = res.settings || null
        if (isLatest() && this.settingsVersion === version && settings) {
          this.setSettingsCache(settings)
        }
        return settings
      })
    },

    ensureSettings() {
      if (!this.authenticated) return Promise.resolve()
      const version = this.settingsVersion
      return ensureRequest('settings', () => this.settingsCache !== null, async ({ isLatest }) => {
        try {
          const res = await api.getSettings()
          if (isLatest() && this.settingsVersion === version && res.settings) {
            this.setSettingsCache(res.settings)
          }
        } catch {}
      })
    },

    setRcloneRemotesCache(remotes: RcloneRemote[]) {
      this.rcloneRemotesCache = Array.isArray(remotes) ? remotes : []
      this.persistCache()
    },

    async refreshRcloneRemotes(): Promise<RcloneRemote[]> {
      if (!this.authenticated) return []
      return runRequest('rclone_remotes', async ({ isLatest }) => {
        const res = await api.listRcloneRemotes()
        const remotes = Array.isArray(res?.remotes) ? res.remotes : []
        if (isLatest()) {
          this.setRcloneRemotesCache(remotes)
        }
        return remotes
      })
    },

    ensureRcloneRemotes() {
      if (!this.authenticated) return Promise.resolve()
      return ensureRequest(
        'rclone_remotes',
        () => this.rcloneRemotesCache !== null,
        async ({ isLatest }) => {
          try {
            const res = await api.listRcloneRemotes()
            if (isLatest()) {
              this.setRcloneRemotesCache(Array.isArray(res?.remotes) ? res.remotes : [])
            }
          } catch {}
        }
      )
    },

    setHistoryCache(data: VideoListResponse, appliedRevision?: number) {
      if (!data || data.page !== 1) return
      const pageSize = Number(data.page_size || this.historyPageSize)
      if (pageSize !== this.historyPageSize) return
      if (appliedRevision !== undefined && appliedRevision < this.historyAppliedRevision) return
      this.historyCache = {
        items: data.items || [],
        total: Number(data.total || 0),
        facets: data.facets || { uploaders: [], qualities: [] },
        stats: data.stats || { total: 0, uploaded: 0, downloaded: 0, baseline: 0, published_7d: 0 },
        page_size: pageSize,
      }
      this.historyLoadedAt = Date.now()
      if (appliedRevision !== undefined) {
        this.historyAppliedRevision = Math.max(this.historyAppliedRevision, appliedRevision)
        this.historyDirty = appliedRevision < this.historyRevision
      } else {
        this.historyAppliedRevision = Math.max(this.historyAppliedRevision, this.historyRevision)
        this.historyDirty = false
      }
      this.persistCache()
    },

    setHistoryViewCache(data: HistoryViewCache | null) {
      if (!data) {
        if (this.historyViewCache === null) return
        this.historyViewCache = null
        this.persistCache()
        return
      }
      const pageSize = Number(data.page_size || this.historyPageSize)
      if (!data.key || pageSize !== this.historyPageSize) return
      this.historyViewCache = {
        key: data.key,
        page: Math.max(1, Number(data.page || 1)),
        total: Math.max(0, Number(data.total || 0)),
        page_size: pageSize,
        items: data.items || [],
      }
      this.persistCache()
    },

    _historyRefreshAllowed(): boolean {
      if (!this.authenticated) return false
      if (typeof document !== 'undefined' && document.visibilityState === 'hidden') return false
      const pathname = typeof window !== 'undefined' ? window.location?.pathname : undefined
      if (typeof pathname === 'string' && pathname) return pathname === '/history'
      // Non-browser contexts (tests/SSR) have no route information; keep refreshing
      // only when a history cache already exists or a history request is in flight.
      return this.historyCache !== null || getInflight('history') !== undefined
    },

    _scheduleTrailingHistoryRefresh() {
      if (this._historyRefreshTimer !== null) return
      if (!this._historyRefreshAllowed()) return
      this._historyRefreshTimer = setTimeout(() => {
        this._historyRefreshTimer = null
        if (!this.authenticated || !this._historyRefreshAllowed()) return
        if (getInflight('history')) {
          this._historyTrailingRefresh = true
          return
        }
        if (!this.historyDirty) return
        this._startHistoryRefresh()
      }, HISTORY_TRAILING_REFRESH_MS)
    },

    _startHistoryRefresh() {
      if (this._historyRefreshTimer !== null) {
        clearTimeout(this._historyRefreshTimer)
        this._historyRefreshTimer = null
      }
      void this.refreshHistory().catch(() => {})
    },

    _handleHistoryRequestSettled() {
      if (getInflight('history')) return
      if (!this._historyTrailingRefresh) return
      this._historyTrailingRefresh = false
      this._scheduleTrailingHistoryRefresh()
    },

    _queueHistoryRefresh() {
      if (!this.authenticated) return
      if (getInflight('history')) {
        this._historyTrailingRefresh = true
        return
      }
      if (!this._historyRefreshAllowed()) return
      if (this._historyRefreshTimer !== null) return
      this._startHistoryRefresh()
    },

    _historyChanged(force = false) {
      this.historyDirty = true
      this.historyLoadedAt = 0
      this.historyViewCache = null
      this.historyRevision++
      invalidateHistoryCaches()
      if (force) {
        if (!this.authenticated) return
        if (getInflight('history')) {
          this._historyTrailingRefresh = true
          return
        }
        this._startHistoryRefresh()
        return
      }
      this._queueHistoryRefresh()
    },

    _refreshWorkspaceAfterResync() {
      this.targetsLoadedAt = 0
      this.tempFilesLoadedAt = 0
      void this.refreshTargets().catch(() => {})
      void this.refreshTempFiles()
      this._historyChanged(true)
      for (const jid of new Set([...jobItemPins.keys(), ...jobItemAccessOrder.keys(), ...jobItemSliceGenerations.keys()])) {
        markJobItemPageSlicesStale(jid)
        scheduleJobItemsReload(this, jid)
      }
    },

    async refreshHistory(filters?: VideoFilters): Promise<VideoListResponse | null> {
      const query = filters === undefined ? this.defaultHistoryFilters() : filters
      if (!this.authenticated) return null
      const startRevision = this.historyRevision
      const request = runRequest('history', async ({ isLatest }) => {
        const res = await api.listVideos(query)
        const isDefault = Object.entries(this.defaultHistoryFilters()).every(([key, value]) =>
          query[key as keyof VideoFilters] === value)
        if (isLatest() && isDefault && startRevision >= this.historyAppliedRevision) {
          this.setHistoryCache(res, startRevision)
          if (startRevision < this.historyRevision) {
            this._historyTrailingRefresh = true
          }
        }
        return res
      })
      void request.finally(() => this._handleHistoryRequestSettled()).catch(() => {})
      return request
    },

    ensureHistory() {
      if (!this.authenticated) return Promise.resolve()
      const startRevision = this.historyRevision
      const request = ensureRequest('history', () => this.hasRouteCache('history'), async ({ isLatest }) => {
        try {
          const res = await api.listVideos(this.defaultHistoryFilters())
          if (isLatest() && startRevision >= this.historyAppliedRevision) {
            this.setHistoryCache(res, startRevision)
            if (startRevision < this.historyRevision) {
              this._historyTrailingRefresh = true
            }
          }
        } catch {}
      })
      void request.finally(() => this._handleHistoryRequestSettled()).catch(() => {})
      return request
    },

    _applyLogClear(mark: LogClearWatermark) {
      const previous = this.logWatermark
      if (previous?.boot_id === mark.boot_id && previous.through_id >= mark.through_id) return
      inflight.delete('logs')
      this.logWatermark = mark
      this.logs = this.logs.filter(entry => entry.boot_id === mark.boot_id && entry.id > mark.through_id)
      this.logsLoaded = true
      this.persistCache()
    },

    _applyLogsSnapshot(incoming: LogEntry[], preserveLiveOnEmpty = false) {
      if (!Array.isArray(incoming)) return
      if (incoming.length === 0 && preserveLiveOnEmpty && this.logs.length > 0) {
        this.logsLoaded = true
        this.persistCache()
        return
      }
      const mark = this.logWatermark
      if (mark && incoming.length) {
        incoming = incoming.filter(entry => entry.boot_id !== mark.boot_id || entry.id > mark.through_id)
        if (!incoming.length) return
      }
      const merged = mergeLogsSnapshot(this.logs, incoming, 500)
      if (merged !== this.logs) {
        this.logs = merged
      }
      this.logsLoaded = true
      this.persistCache()
    },

    async refreshLogs(): Promise<LogEntry[]> {
      if (!this.authenticated) return []
      return runRequest('logs', async ({ isLatest }) => {
        const liveBefore = liveLogVersion
        try {
          const res = await api.getLogs()
          if (isLatest()) {
            this._applyLogsSnapshot(res.items || [], liveLogVersion > liveBefore)
          }
          return this.logs
        } catch {
          if (isLatest()) {
            this.logsLoaded = true
          }
          return this.logs
        }
      })
    },

    ensureLogs() {
      if (!this.authenticated) return Promise.resolve()
      return ensureRequest('logs', () => this.logsLoaded, async ({ isLatest }) => {
        const liveBefore = liveLogVersion
        try {
          const res = await api.getLogs()
          if (isLatest()) {
            this._applyLogsSnapshot(res.items || [], liveLogVersion > liveBefore)
          }
        } catch {
          if (isLatest()) {
            this.logsLoaded = true
          }
        }
      })
    },

    async ensureRouteData(routeName: RouteName, filteredHistory = false): Promise<void> {
      if (!this.authenticated) return
      const tasks: Promise<unknown>[] = [this.ensureOverview()]
      if (routeName === 'download') {
        tasks.push(this.ensureTempFiles(), this.ensureJobs(), this.ensureTargets())
      } else if (routeName === 'jobs') {
        tasks.push(this.ensureJobs(), this.ensureTargets())
      } else if (routeName === 'targets') {
        tasks.push(this.ensureTargets(), this.ensureSettings())
      } else if (routeName === 'history' && !filteredHistory) {
        tasks.push(this.ensureHistory())
      } else if (routeName === 'logs') {
        tasks.push(this.ensureLogs())
      } else if (routeName === 'settings') {
        tasks.push(this.ensureSettings(), this.ensureRcloneRemotes())
      }
      await Promise.all(tasks)
    },

    prefetchAll(filteredHistory = false) {
      if (!this.authenticated) return
      // Non-blocking background warm-up so switching to any sidebar tab is instant with zero loading flash
      Promise.allSettled([
        this.ensureOverview(),
        this.ensureJobs(),
        this.ensureTempFiles(),
        this.ensureTargets(),
        this.ensureSettings(),
        this.ensureRcloneRemotes(),
        ...(filteredHistory ? [] : [this.ensureHistory()]),
        this.ensureLogs(),
      ])
    },

    removeJobs(jobIds: number[]) {
      const idSet = new Set(jobIds.map((x) => Number(x)))
      if (!idSet.size) return
      deletionVersion++
      this.jobs = this.jobs.filter((j) => !idSet.has(Number(j.id)))
      for (const jid of idSet) {
        deletedJobVersions.set(jid, deletionVersion)
        evictJobItems(this, jid)
        inflight.delete(`jobDetail:${jid}`)
        this._clearJobTelemetry(jid)
        this.clearJobCancelling(jid)
      }
      this.persistCache()
    },

    async loadJobDetail(jobId: number, query?: JobDetailQuery, signal?: AbortSignal): Promise<JobDetailResponse> {
      signal?.throwIfAborted()
      const jid = Number(jobId)
      const normalizedQuery = normalizeJobDetailQuery(query)
      const querySig = jobDetailQuerySignature(normalizedQuery)
      const key = `jobDetail:${jid}` as const
      const existing = getInflight(key)
      if (existing && jobDetailInflightQuery.get(jid) === querySig) return existing
      clearTimeout(jobItemsReloadTimers.get(jid))
      jobItemsReloadTimers.delete(jid)
      jobItemsReloadDeadlines.delete(jid)
      if (normalizedQuery) jobDetailQueries.set(jid, normalizedQuery)
      else jobDetailQueries.delete(jid)
      jobDetailInflightQuery.set(jid, querySig)
      const request = runRequest(key, async ({ isLatest }) => {
        signal?.throwIfAborted()
        const version = progressVersion
        const progressUpdates = new Map<number, number>()
        const updates = new Map<number, JobItemRecord>()
        detailUpdates.set(jid, updates)
        detailProgressVersions.set(jid, progressUpdates)
        let res
        try {
          const prefetchKey = normalizedQuery ? `${jid}:${querySig}` : ''
          const pendingSlice = prefetchKey ? jobItemSlicePrefetches.get(prefetchKey) : undefined
          // A visible load owns this request now, so closing unrelated speculative loads leaves it alone.
          if (pendingSlice) jobItemSlicePrefetches.delete(prefetchKey)
          const generation = jobItemSliceGenerations.get(jid)
          const fetchDetail = () => signal
            ? api.getJob(jid, normalizedQuery, signal)
            : normalizedQuery ? api.getJob(jid, normalizedQuery) : api.getJob(jid)
          res = pendingSlice ? await pendingSlice.request : await fetchDetail()
          if (pendingSlice && generation !== jobItemSliceGenerations.get(jid) && isLatest()) {
            res = await fetchDetail()
          }
        } finally {
          if (detailUpdates.get(jid) === updates) detailUpdates.delete(jid)
          if (detailProgressVersions.get(jid) === progressUpdates) detailProgressVersions.delete(jid)
          if (isLatest() && jobDetailInflightQuery.get(jid) === querySig) {
            jobDetailInflightQuery.delete(jid)
          }
        }
        if (!isLatest()) return res
        const current = this.jobs.find((job) => job.id === jid)
        if (res?.job && Number(res.job.params?.resume_count || 0) < Number(current?.params?.resume_count || 0)) {
          scheduleJobItemsReload(this, jid)
          return res
        }
        if (res?.job && this._upsertJob(res.job) !== false && !isActiveJobStatus(res.job.status) && this.isJobCancelling(jid)) {
          this._clearFinishedJobState(jid)
        }
        if (Array.isArray(res?.items)) {
          pendingItemUpdates?.delete(jid)
          const isPaginated = Boolean(res.paginated)
          const rows = new Map(res.items.map((item) => [item.id, item]))
          const statusCounts: JobStatusCounts = res.status_counts
            ? { ...res.status_counts }
            : computeStatusCounts(res.items)
          const resStatus = String(res.status || normalizedQuery?.status || 'all').trim() || 'all'
          const resPage = Math.max(1, Number(res.page || normalizedQuery?.page || 1))
          const resPageSize = Math.max(1, Number(res.page_size || normalizedQuery?.page_size || res.items.length || DEFAULT_JOB_ITEMS_PAGE_SIZE))
          let needsFollowupReload = false
          let countsAdjusted = false

          for (const item of updates.values()) {
            const existingRow = rows.get(item.id)
            if (isOlderItemUpdate(item, existingRow)) continue
            if (item.status !== 'downloading' && item.status !== 'remuxing' && item.status !== 'uploading') {
              pendingLiveProgress?.delete(item.id)
              delete this.liveProgress[item.id]
            }
            if (existingRow) {
              const prevStatus = existingRow.status
              const merged = { ...existingRow, ...item }
              if (isPaginated && resStatus !== 'all' && merged.status !== resStatus) {
                rows.delete(item.id)
                needsFollowupReload = true
              } else {
                rows.set(item.id, merged)
              }
              if (prevStatus !== merged.status) {
                countsAdjusted = true
                if (prevStatus) {
                  const dec = Math.max(0, Number(statusCounts[prevStatus] || 0) - 1)
                  if (dec > 0) statusCounts[prevStatus] = dec
                  else delete statusCounts[prevStatus]
                }
                if (merged.status) {
                  statusCounts[merged.status] = Number(statusCounts[merged.status] || 0) + 1
                }
              }
            } else if (!isPaginated) {
              rows.set(item.id, item)
              if (item.status) {
                countsAdjusted = true
                statusCounts[item.status] = Number(statusCounts[item.status] || 0) + 1
              }
            } else if (
              (resStatus !== 'all' && item.status === resStatus) ||
              (resStatus === 'all' && resPage === 1 && rows.size < resPageSize)
            ) {
              needsFollowupReload = true
            }
          }

          const items = [...rows.values()]
          const countedTotalAll = Object.values(statusCounts).reduce<number>((sum, n) => sum + Number(n || 0), 0)
          const totalAll = !countsAdjusted && typeof res.total_all === 'number'
            ? res.total_all
            : isPaginated
              ? Math.max(Number(res.total_all || 0), countedTotalAll)
              : items.length
          const filteredTotal = !countsAdjusted && typeof res.total === 'number'
            ? res.total
            : resStatus === 'all'
              ? totalAll
              : Number(statusCounts[resStatus] || 0)

          const pageMeta: JobItemPageMeta = {
            paginated: isPaginated,
            page: resPage,
            page_size: resPageSize,
            status: resStatus,
            total: filteredTotal,
            total_all: totalAll,
            status_counts: statusCounts,
          }
          this.jobItems[jid] = markRaw(items)
          this.jobItemMeta[jid] = pageMeta
          if (isPaginated) {
            const actualQuery = { page: resPage, page_size: resPageSize, status: resStatus }
            jobDetailQueries.set(jid, actualQuery)
            saveJobItemPageSlice(jid, jobDetailQuerySignature(actualQuery), items, pageMeta)
          } else {
            jobItemPageCache.delete(jid)
          }
          indexJobItems(jid, items)
          const status = this.jobs.find((job) => job.id === jid)?.status || res.job?.status
          touchJobItems(jid, status)
          const canHydrateLive = isActiveJobStatus(status) && !this.isJobCancelling(jid)
          if (canHydrateLive) {
            const hydratedFromLive = new Set<number>()
            const hasServerLive = Boolean(res.live_progress && typeof res.live_progress === 'object')
            const authoritativeLiveIds = new Set<number>()
            if (hasServerLive && res.live_progress) {
              for (const prog of Object.values(res.live_progress)) {
                if (!prog || Number(prog.job_id) !== jid) continue
                const itemId = Number(prog.item_id)
                if (!itemId || isTerminalProgressGuarded(itemId)) continue
                authoritativeLiveIds.add(itemId)
                if ((progressUpdates.get(itemId) ?? 0) > version) continue
                hydratedFromLive.add(itemId)
                this.liveProgress[itemId] = {
                  job_id: jid,
                  item_id: itemId,
                  bytes_downloaded: Number(prog.bytes_downloaded || 0),
                  bytes_total: Number(prog.bytes_total || 0),
                  speed_bps: Number(prog.speed_bps || 0),
                  phase: prog.phase || 'downloading',
                  ...(prog.estimated_total !== undefined ? { estimated_total: Boolean(prog.estimated_total) } : {}),
                }
              }
            }
            for (const it of items) {
              if (it.status !== 'downloading' && it.status !== 'remuxing' && it.status !== 'uploading') continue
              if (isTerminalProgressGuarded(it.id)) continue
              authoritativeLiveIds.add(it.id)
              if (hydratedFromLive.has(it.id)) continue
              if ((progressUpdates.get(it.id) ?? 0) > version) continue
              const isUploading = it.status === 'uploading'
              const itemPhase = String(it.progress_phase || '').toLowerCase()
              const validPhase = isUploading
                ? (itemPhase === 'verifying' || itemPhase === 'queued' ? itemPhase : 'uploading')
                : (it.status === 'remuxing' || itemPhase === 'remuxing' ? 'remuxing' : 'downloading')
              this.liveProgress[it.id] = {
                job_id: jid,
                item_id: it.id,
                bytes_downloaded: isUploading
                  ? Number(it.upload_bytes || 0)
                  : (validPhase === 'remuxing' && itemPhase !== 'remuxing' ? 0 : Number(it.bytes_downloaded || 0)),
                bytes_total: Number(it.bytes_total || 0),
                speed_bps: Number(it.speed_bps || 0),
                phase: validPhase,
              }
            }
            if (hasServerLive) {
              for (const [rawId, entry] of Object.entries(this.liveProgress || {})) {
                if (!entry || Number(entry.job_id) !== jid) continue
                const idNum = Number(rawId)
                if (authoritativeLiveIds.has(idNum)) continue
                if ((progressUpdates.get(idNum) ?? 0) > version) continue
                delete this.liveProgress[rawId]
                pendingLiveProgress?.delete(idNum)
              }
            }
          }
          trimJobItemsCache(this)
          if (needsFollowupReload) {
            scheduleJobItemsReload(this, jid, JOB_ITEMS_RELOAD_DEBOUNCE_MS)
          }
          if (jid === Number(this.overview?.current_job?.id)) this.persistCache()
        }
        return res
      })
      if (signal) {
        const abort = () => {
          if (getInflight(key) !== request) return
          inflight.delete(key)
          jobDetailInflightQuery.delete(jid)
        }
        const cleanup = () => signal.removeEventListener('abort', abort)
        signal.addEventListener('abort', abort, { once: true })
        void request.then(cleanup, cleanup)
      }
      return request
    },

    pinJobDetail(jobId: number): () => void {
      const jid = Number(jobId)
      jobItemPins.set(jid, (jobItemPins.get(jid) || 0) + 1)
      this.touchJobDetail(jid)
      return () => {
        const count = jobItemPins.get(jid)
        if (count !== undefined && count > 1) jobItemPins.set(jid, count - 1)
        else jobItemPins.delete(jid)
        trimJobItemsCache(this)
      }
    },

    touchJobDetail(jobId: number) {
      const jid = Number(jobId)
      if (Array.isArray(this.jobItems[jid])) touchJobItems(jid)
    },

    ensureJobDetail(jobId: number, query?: JobDetailQuery, signal?: AbortSignal): Promise<JobDetailResponse | void> {
      const jid = Number(jobId)
      if (!this.authenticated || !jid) return Promise.resolve()
      const normalizedQuery = normalizeJobDetailQuery(query)
      if (Array.isArray(this.jobItems[jid]) && matchesJobDetailMeta(this.jobItemMeta[jid], normalizedQuery)) {
        this.touchJobDetail(jid)
        return Promise.resolve()
      }
      const querySig = jobDetailQuerySignature(normalizedQuery)
      const existing = getInflight(`jobDetail:${jid}`)
      if (existing && jobDetailInflightQuery.get(jid) === querySig) return existing
      return this.loadJobDetail(jid, normalizedQuery, signal).catch(() => {})
    },

    prefetchJobDetail(jobId: number, query?: JobDetailQuery, signal?: AbortSignal): Promise<JobDetailResponse | void> {
      return this.ensureJobDetail(jobId, query, signal)
    },

    cancelJobDetailSlicePrefetches(jobId: number) {
      abortJobItemSlicePrefetches(jobId)
    },

    activateJobDetailSlice(jobId: number, query?: JobDetailQuery): { hit: boolean; fresh: boolean; page?: number } {
      const jid = Number(jobId)
      const normalizedQuery = normalizeJobDetailQuery(query)
      if (!jid || !normalizedQuery) return { hit: false, fresh: false }
      const sig = jobDetailQuerySignature(normalizedQuery)
      const cached = jobItemPageCache.get(jid)?.get(sig)
      if (!cached) return { hit: false, fresh: false }
      const currentMeta = this.jobItemMeta[jid]
      const statusCounts = currentMeta?.status_counts
        ? { ...currentMeta.status_counts }
        : { ...cached.meta.status_counts }
      const totalAll = currentMeta ? Math.max(currentMeta.total_all, cached.meta.total_all) : cached.meta.total_all
      const nextMeta: JobItemPageMeta = {
        ...cached.meta,
        total_all: totalAll,
        total: cached.meta.status === 'all' ? totalAll : Number(statusCounts[cached.meta.status] ?? cached.meta.total),
        status_counts: statusCounts,
      }
      this.jobItems[jid] = markRaw(cached.items)
      this.jobItemMeta[jid] = nextMeta
      // Supersede any older in-flight loadJobDetail so a late response from the previous tab cannot overwrite this slice.
      inflight.delete(`jobDetail:${jid}`)
      jobDetailInflightQuery.delete(jid)
      jobDetailQueries.set(jid, { page: nextMeta.page, page_size: nextMeta.page_size, status: nextMeta.status })
      indexJobItems(jid, cached.items)
      const status = this.jobs.find((job) => job.id === jid)?.status
      touchJobItems(jid, status)
      const fresh = !cached.stale && (!isActiveJobStatus(status) || (Date.now() - cached.fetchedAt) < ACTIVE_SLICE_FRESH_MS)
      return { hit: true, fresh, page: nextMeta.page }
    },

    prefetchJobDetailSlice(jobId: number, query: JobDetailQuery): Promise<JobDetailResponse | void> {
      const jid = Number(jobId)
      const normalizedQuery = normalizeJobDetailQuery(query)
      if (!this.authenticated || !jid || !normalizedQuery) return Promise.resolve()
      const sig = jobDetailQuerySignature(normalizedQuery)
      const currentMeta = this.jobItemMeta[jid]
      if (currentMeta && !currentMeta.paginated) return Promise.resolve()
      const status = this.jobs.find((job) => job.id === jid)?.status
      const existingCached = jobItemPageCache.get(jid)?.get(sig)
      if (existingCached && !existingCached.stale && (!isActiveJobStatus(status) || (Date.now() - existingCached.fetchedAt) < ACTIVE_SLICE_FRESH_MS)) {
        return Promise.resolve()
      }
      const prefetchKey = `${jid}:${sig}`
      const existingInflight = jobItemSlicePrefetches.get(prefetchKey)
      if (existingInflight) return existingInflight.request.catch(() => {})
      if (getInflight(`jobDetail:${jid}`) && jobDetailInflightQuery.get(jid) === sig) {
        return Promise.resolve()
      }
      const epoch = sessionEpoch
      const generation = jobItemSliceGenerations.get(jid) ?? ++nextJobItemSliceGeneration
      jobItemSliceGenerations.set(jid, generation)
      const controller = new AbortController()
      const req = api.getJob(jid, normalizedQuery, controller.signal)
        .then((res) => {
          if (controller.signal.aborted || epoch !== sessionEpoch || !this.authenticated || deletedJobVersions.has(jid) ||
              jobItemSliceGenerations.get(jid) !== generation) return res
          if (Array.isArray(res?.items) && res.paginated) {
            const statusCounts: JobStatusCounts = res.status_counts
              ? { ...res.status_counts }
              : computeStatusCounts(res.items)
            const resStatus = String(res.status || normalizedQuery.status || 'all').trim() || 'all'
            const resPage = Math.max(1, Number(res.page || normalizedQuery.page || 1))
            const resPageSize = Math.max(1, Number(res.page_size || normalizedQuery.page_size || DEFAULT_JOB_ITEMS_PAGE_SIZE))
            const totalAll = typeof res.total_all === 'number'
              ? res.total_all
              : Object.values(statusCounts).reduce<number>((sum, n) => sum + Number(n || 0), 0)
            const filteredTotal = typeof res.total === 'number'
              ? res.total
              : resStatus === 'all'
                ? totalAll
                : Number(statusCounts[resStatus] || 0)
            const sliceMeta: JobItemPageMeta = {
              paginated: true,
              page: resPage,
              page_size: resPageSize,
              status: resStatus,
              total: filteredTotal,
              total_all: totalAll,
              status_counts: statusCounts,
            }
            const actualSig = jobDetailQuerySignature({ page: resPage, page_size: resPageSize, status: resStatus })
            saveJobItemPageSlice(jid, actualSig, res.items, sliceMeta)
            if (actualSig !== sig) {
              saveJobItemPageSlice(jid, sig, res.items, sliceMeta)
            }
          }
          return res
        })
        .finally(() => {
          if (jobItemSlicePrefetches.get(prefetchKey)?.request === req) {
            jobItemSlicePrefetches.delete(prefetchKey)
          }
        })
      jobItemSlicePrefetches.set(prefetchKey, { request: req, controller })
      return req.catch(() => {})
    },

    _upsertJob(job: JobRecord): false | void {
      if (deletedJobVersions.has(job.id)) return false
      job = jobListSummary(job)
      this._clearPreviousCancellation(job)
      const idx = this.jobs.findIndex((j) => j.id === job.id)
      let orderChanged = idx < 0
      const previousJob = idx >= 0 ? this.jobs[idx] : undefined
      if (idx >= 0) {
        const cur = this.jobs[idx]
        if (isOlderJobUpdate(job, cur)) return false
        const unchanged =
          cur.status === job.status &&
          cur.total_items === job.total_items &&
          cur.done_items === job.done_items &&
          cur.uploaded_items === job.uploaded_items &&
          cur.failed_items === job.failed_items &&
          cur.skipped_items === job.skipped_items &&
          cur.error_message === job.error_message &&
          cur.started_at === job.started_at &&
          cur.finished_at === job.finished_at &&
          cur.label === job.label &&
          cur.export_text === job.export_text &&
          cur.has_export_text === job.has_export_text &&
          cur.params_json === job.params_json &&
          cur.revision === job.revision
        if (unchanged) {
          if (!isActiveJobStatus(job.status)) this._clearTerminalJobTelemetry(job)
          return
        }
        orderChanged = jobListPriority(cur.status) !== jobListPriority(job.status) || cur.finished_at !== job.finished_at
        this.jobs[idx] = { ...cur, ...job }
        if (job.has_export_text !== undefined) {
          delete this.jobs[idx].export_text
          delete this.jobs[idx].params_json
        }
      } else {
        this.jobs.unshift(job)
      }
      updateCachedJobStatus(this, job, previousJob)
      if (!isActiveJobStatus(job.status)) this._clearTerminalJobTelemetry(job)
      trimJobItemsCache(this)
      if (orderChanged) {
        this.jobs.sort(compareJobListOrder)
      }
      if (this.jobs.length > this.jobsLimit) {
        this.jobs = this.jobs.slice(0, this.jobsLimit)
        this.jobsFetchedLimit = Math.min(this.jobsFetchedLimit, this.jobsLimit)
      }
      this.persistCache()
    },

    _upsertItem(item: JobItemRecord) {
      queueItemUpdate(this, item)
    },

    startRealtime() {
      if (this._wsClient) return
      this._wsOpenedOnce = false
      this._wsDisconnectedOnce = false
      if (this._wsGraceTimer) {
        clearTimeout(this._wsGraceTimer)
        this._wsGraceTimer = null
      }
      this._wsGraceTimer = setTimeout(() => {
        this._wsGraceTimer = null
        if (!this._wsOpenedOnce) {
          this.wsConnected = false
        }
      }, 2000)
      this._wsClient = new EventStreamClient({
        onStatusChange: (ok) => {
          if (this._wsGraceTimer) {
            clearTimeout(this._wsGraceTimer)
            this._wsGraceTimer = null
          }
          if (!ok) this._wsDisconnectedOnce = true
          const reconnected = ok && (this._wsOpenedOnce || this._wsDisconnectedOnce) && !this.wsConnected
          if (ok) this._wsOpenedOnce = true
          this.wsConnected = ok
          const cancelling = Object.keys(this.cancellingJobIds).length > 0
          if (ok && this.authenticated && (reconnected || cancelling || this.jobs.length ||
            this.jobsLoadedAt > 0 || getInflight('jobs') || (this.hydratedFromCache && this.jobsLoaded))) {
            void this.refreshJobs(undefined, true)
          }
          if ((reconnected || (ok && cancelling)) && this.authenticated) {
            this.refreshOverview()
            if (reconnected) {
              clearTimeout(this._resyncTimer ?? undefined)
              this._resyncTimer = null
              this._refreshWorkspaceAfterResync()
            } else {
              for (const [jid, status] of jobItemAccessOrder) {
                if (isActiveJobStatus(status) || jobItemPins.has(jid)) scheduleJobItemsReload(this, jid)
              }
            }
          }
        },
        onUnauthorized: () => {
          this.handleUnauthorized()
          if (typeof window !== 'undefined' && window.location.pathname !== '/login') {
            window.location.assign('/login')
          }
        },
        onEvent: (msg) => {
          if (msg.type === 'snapshot') {
            clearPendingLiveProgress()
            clearPendingSchedulerStatus()
            this._applyLogsSnapshot(msg.data?.logs || [])
            this.liveProgress = msg.data?.live_progress || {}
            this.schedulerStatus = msg.data?.scheduler_status || {}
            this.scanStatus = msg.data?.scan_status || {}
            const stopping = new Set(msg.data?.cancelling_jobs || [])
            for (const job of this.jobs) {
              if (!stopping.has(job.id)) this._clearPreviousCancellation(job)
            }
            for (const jobId of stopping) this.markJobCancelling(jobId, true)
            for (const jobId of Object.keys(this.cancellingJobIds)) this._clearJobTelemetry(Number(jobId))
          } else if (msg.type === 'logs_cleared') {
            this._applyLogClear(msg.data)
          } else if (msg.type === 'log') {
            const entry = msg.data
            const mark = this.logWatermark
            if (mark && entry.boot_id === mark.boot_id && entry.id <= mark.through_id) return
            liveLogVersion++
            const nextLogs = appendLiveLog(this.logs, entry, 500)
            if (nextLogs !== this.logs) {
              this.logs = nextLogs
            }
            this.logsLoaded = true
            this.persistCache()
          } else if (msg.type === 'job_updated') {
            const previous = this.jobs.find((job) => job.id === msg.data.id)
            if (this._upsertJob(msg.data) === false) return
            if (isActiveJobStatus(msg.data.status)) {
              if (previous?.status !== msg.data.status || Date.now() - this._overviewRequestedAt >= 5_000) {
                this._scheduleOverviewRefresh()
              }
            } else {
              flushPendingItemUpdates(this)
              markJobItemPageSlicesStale(msg.data.id)
              if (jobItemPins.has(msg.data.id)) scheduleJobItemsReload(this, msg.data.id)
              if (!this._clearFinishedJobState(msg.data.id)) this._scheduleOverviewRefresh()
              this.refreshTempFiles()
              this.targetsLoadedAt = 0
              if (this.targetsCache !== null) {
                this.refreshTargets().catch(() => {})
              }
              this._historyChanged()
            }
          } else if (msg.type === 'job_cancelling') {
            const { job_id, cancelling } = msg.data
            if (cancelling) {
              this.markJobCancelling(job_id, true)
            } else if (this.isJobCancelling(job_id)) {
              // The server clears its runtime flag immediately before the terminal job update.
              // Keep the stopping UI latched until that update, avoiding a frame of running state.
              this._scheduleOverviewRefresh()
            }
          } else if (msg.type === 'item_updated') {
            this._upsertItem(msg.data)
          } else if (msg.type === 'job_items_changed') {
            if (msg.data?.job_id) markJobItemPageSlicesStale(Number(msg.data.job_id))
            scheduleJobItemsReload(this, msg.data?.job_id)
          } else if (msg.type === 'jobs_deleted') {
            this.removeJobs(msg.data.job_ids)
          } else if (msg.type === 'resync_required') {
            const mark: Partial<LogClearWatermark> = msg.data
            if (typeof mark?.boot_id === 'string' && typeof mark.through_id === 'number') {
              this._applyLogClear({ boot_id: mark.boot_id, through_id: mark.through_id })
            }
            // Invalidate speculative responses immediately, but refresh once at the end of the window.
            for (const jid of jobItemSliceGenerations.keys()) markJobItemPageSlicesStale(jid)
            if (this._resyncTimer !== null) return
            const epoch = sessionEpoch
            this._resyncTimer = setTimeout(async () => {
              this._resyncTimer = null
              if (!this.authenticated || epoch !== sessionEpoch) return
              this._refreshWorkspaceAfterResync()
              void this.refreshLogs()
              await Promise.allSettled([getInflight('jobs'), getInflight('overview')])
              if (!this.authenticated || epoch !== sessionEpoch) return
              void this.refreshJobs()
              void this.refreshOverview()
            }, 1200)
          } else if (msg.type === 'item_progress') {
            if ('cleared' in msg.data && msg.data.cleared) {
              clearSingleLiveProgress(this, Number(msg.data.job_id || 0), Number(msg.data.item_id || 0))
            } else if (!this.isJobCancelling(msg.data.job_id)) {
              queueLiveProgress(this, msg.data as LiveProgressEntry)
            }
          } else if (msg.type === 'job_scheduler') {
            const jid = Number(msg.data?.job_id)
            if (jid > 0) {
              if (msg.data?.cleared) {
                clearPendingSchedulerStatus(jid)
                delete this.schedulerStatus[jid]
              } else if (!this.isJobCancelling(jid)) {
                queueSchedulerStatus(this, jid, msg.data)
              }
            }
          } else if (msg.type === 'job_scan') {
            const jid = Number(msg.data?.job_id)
            if (jid > 0) {
              if (msg.data?.cleared) {
                delete this.scanStatus[jid]
              } else if (!this.isJobCancelling(jid)) {
                this.scanStatus[jid] = msg.data
              }
            }
          } else if (msg.type === 'overview_changed') {
            this._scheduleOverviewRefresh()
          } else if (msg.type === 'targets_changed') {
            this.targetsLoadedAt = 0
            if (msg.data?.affects_history !== false) this._historyChanged()
            this.refreshTargets().catch(() => {})
            this._scheduleOverviewRefresh()
          } else if (msg.type === 'history_changed') {
            this._historyChanged()
          } else if (msg.type === 'subscriptions_changed') {
            this.clearSubscriptionsCache()
          }
        },
      })
      this._wsClient.connect()
    },

    stopRealtime() {
      clearTimeout(this._resyncTimer ?? undefined)
      this._resyncTimer = null
      clearPendingLiveProgress()
      clearPendingSchedulerStatus()
      clearPendingItemUpdates()
      if (this._wsGraceTimer) {
        clearTimeout(this._wsGraceTimer)
        this._wsGraceTimer = null
      }
      this._wsOpenedOnce = false
      if (this._wsClient) {
        this._wsClient.disconnect()
        this._wsClient = null
      }
      this.wsConnected = false
    },

    async clearLogs() {
      const epoch = sessionEpoch
      const result = await api.clearLogs()
      if (epoch !== sessionEpoch) return
      if (result.boot_id && result.through_id !== undefined) {
        this._applyLogClear({ boot_id: result.boot_id, through_id: result.through_id })
      } else {
        inflight.delete('logs')
        this.logs = []
        this.persistCache()
      }
    },
  },
})

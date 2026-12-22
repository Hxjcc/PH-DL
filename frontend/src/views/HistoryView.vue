<script setup lang="ts">
import { getErrorMessage } from '../utils/errors'
import { computed, nextTick, onUnmounted, reactive, ref, shallowRef, watch } from 'vue'
import { onViewActivated, onViewDeactivated } from '../composables/useViewActivation'
import { useRoute, useRouter, type LocationQuery } from 'vue-router'
import {
  Search,
  Trash2,
  ChevronLeft,
  ChevronRight,
  RefreshCw,
  Loader2,
  Database,
  CloudUpload,
  HardDriveDownload,
  Bookmark,
  Layers,
  Sparkles,
  CalendarDays,
  SlidersHorizontal,
  X,
} from 'lucide-vue-next'
import { api } from '../api/client'
import type { VideoFilters, VideoRecord } from '../types/api'
import { useAppStore } from '../stores/app'
import { formatBytes, formatDateTime, formatPublishedDate, formatVideoDuration, videoStatusMeta } from '../utils/format'
import {
  buildHistoryQueryKey,
  cancelHistoryPrefetches,
  getInflightHistoryPrefetch,
  invalidateHistoryCaches,
  prefetchHistoryQuery,
  readHistoryMetaCache,
  readHistoryQueryCache,
  writeHistoryMetaCache,
  writeHistoryQueryCache,
  type HistoryFacets,
  type HistoryStats,
} from '../utils/historyCache'
import Card from '../components/ui/Card.vue'
import Button from '../components/ui/Button.vue'
import Badge from '../components/ui/Badge.vue'
import Input from '../components/ui/Input.vue'
import Select from '../components/ui/Select.vue'
import Checkbox from '../components/ui/Checkbox.vue'
import ConfirmPopover from '../components/ui/ConfirmPopover.vue'
import VideoPlaybackDialog from '../components/VideoPlaybackDialog.vue'
import SiteBadge from '../components/SiteBadge.vue'
import { HISTORY_PAGE_SIZES } from '../utils/listPreferences'
import { firstQueryStr, isDefaultHistoryQuery, parseHistoryRouteQuery } from '../utils/historyRoute'
import { safeExternalVideoUrl } from '../utils/videoLinks'
import { scheduleAfterPaint } from '../utils/afterPaint'

const store = useAppStore()
const route = useRoute()
const router = useRouter()

type Timer = ReturnType<typeof setTimeout>

const initialRouteFilters = route.name === 'history' ? parseHistoryRouteQuery(route.query) : parseHistoryRouteQuery({})
const initialIsDefault = isDefaultHistoryQuery(initialRouteFilters)
const desktopMedia = typeof window !== 'undefined' ? window.matchMedia?.('(min-width: 768px)') : undefined
const isDesktop = ref(desktopMedia?.matches ?? false)

function updateDesktopLayout() {
  isDesktop.value = desktopMedia?.matches ?? false
}

const cached = store.hasRouteCache('history') ? store.historyCache : null
const filters = reactive<VideoFilters>({
  ...initialRouteFilters,
  page_size: store.historyPageSize,
})
const initialQueryKey = buildHistoryQueryKey(filters)
const cachedView =
  !initialIsDefault &&
  store.historyViewCache &&
  store.historyViewCache.key === initialQueryKey &&
  Number(store.historyViewCache.page_size || 0) === filters.page_size
    ? store.historyViewCache
    : null
const initialHydratedList = Boolean((cached && initialIsDefault) || cachedView)
const loading = ref(false)
const fetching = ref(false)
const refreshing = ref(false)
const mobileFiltersOpen = ref(false)
const mobileFiltersMounted = ref(false)
function toggleMobileFilters() {
  if (!mobileFiltersMounted.value) mobileFiltersMounted.value = true
  mobileFiltersOpen.value = !mobileFiltersOpen.value
}
const enriching = ref(false)
const batchDeleting = ref(false)
const playingVideo = shallowRef<VideoRecord | null>(null)
let playbackTrigger: HTMLElement | null = null
const selectedViewkeys = ref(new Set<string>())
const deleteLocalSingle = ref(false)
const deleteLocalBatch = ref(false)
const activeDeleteKey = ref('')
const deletePopoverDefaultOpen = ref(false)
const items = shallowRef(
  cached && initialIsDefault ? [...cached.items] : cachedView ? [...cachedView.items] : []
)
const INITIAL_MOBILE_ITEMS = 8
const renderAllMobileItems = ref(typeof requestAnimationFrame !== 'function')
let cancelMobileHydrate: (() => void) | null = null

function scheduleFullMobileItems() {
  if (renderAllMobileItems.value) return
  cancelMobileHydrate?.()
  cancelMobileHydrate = scheduleAfterPaint(() => {
    cancelMobileHydrate = null
    renderAllMobileItems.value = true
  })
}

const renderedMobileItems = computed(() =>
  renderAllMobileItems.value || items.value.length <= INITIAL_MOBILE_ITEMS
    ? items.value
    : items.value.slice(0, INITIAL_MOBILE_ITEMS)
)
const total = ref(cached && initialIsDefault ? cached.total : cachedView ? cachedView.total : 0)
const hasLoadedList = ref(initialHydratedList)
const facets = shallowRef<HistoryFacets>(
  cached
    ? {
        uploaders: [...(cached.facets?.uploaders || [])],
        uploader_labels: { ...(cached.facets?.uploader_labels || {}) },
        qualities: [...(cached.facets?.qualities || [])],
      }
    : { uploaders: [], uploader_labels: {}, qualities: [] }
)
const stats = ref<HistoryStats>(
  cached
    ? Object.assign({ published_7d: 0 }, cached.stats)
    : store.overview?.videos
      ? Object.assign({ published_7d: 0 }, store.overview.videos)
      : { total: 0, uploaded: 0, downloaded: 0, baseline: 0, published_7d: 0 }
)

const statsSite = ref<VideoFilters['site'] | null>(cached || store.overview?.videos ? '' : null)
if (cached?.stats && cached?.facets) {
  writeHistoryMetaCache('', cached.stats, cached.facets)
  if (initialIsDefault) {
    writeHistoryQueryCache(initialQueryKey, [...cached.items], cached.total)
  }
}
if (cachedView) {
  writeHistoryQueryCache(initialQueryKey, [...cachedView.items], cachedView.total, cachedView.page)
}
const loadingHistory = computed(() =>
  loading.value ||
  (!hasLoadedList.value && items.value.length === 0) ||
  (store.hydratedFromCache && isDefaultFilters() && !store.hasRouteCache('history'))
)

const siteOptions = [
  { label: '全部站点', value: '' },
  { label: 'PornHub', value: 'pornhub' },
  { label: 'xHamster', value: 'xhamster' },
] as const

const timeRangeOptions = [
  { label: '全部时间', value: '' },
  { label: '近 7 天发布', value: 'published_7d' },
  { label: '近 30 天发布', value: 'published_30d' },
  { label: '近 7 天入库', value: 'activity_7d' },
] as const

const sortOptions = [
  { label: '按记录时间', value: 'activity' },
  { label: '按发布日期', value: 'published' },
] as const

const pageSizeOptions = HISTORY_PAGE_SIZES.map((value) => ({ label: `${value} 条`, value }))

const totalPages = computed(() => Math.max(1, Math.ceil(total.value / filters.page_size)))
const metadataCandidates = computed(
  () => statsSite.value === filters.site ? stats.value.baseline_missing_metadata ?? stats.value.baseline ?? 0 : 0
)
const metadataScope = computed(() => filters.site === 'pornhub' ? 'PornHub' : filters.site === 'xhamster' ? 'xHamster' : '全站')

const selectedCount = computed(() => selectedViewkeys.value.size)
const activeFilterCount = computed(() => {
  let count = 0
  if (filters.site) count += 1
  if (filters.uploader) count += 1
  if (filters.status) count += 1
  if (filters.time_range) count += 1
  if (filters.quality) count += 1
  if (filters.sort_by && filters.sort_by !== 'activity') count += 1
  return count
})

function resetAllFilters() {
  const siteChanged = filters.site !== ''
  filters.site = ''
  filters.uploader = ''
  filters.status = ''
  filters.time_range = ''
  filters.quality = ''
  filters.sort_by = 'activity'
  sortBeforeTimeRange = null
  if (siteChanged) changeSiteFilter()
  else changeFilter()
}
const selectedHasLocalFiles = computed(() =>
  items.value.some(
    (v) => selectedViewkeys.value.has(v.viewkey) && (v.status === 'downloaded' || Boolean(v.local_path))
  )
)
const allSelected = computed(
  () => items.value.length > 0 && selectedViewkeys.value.size === items.value.length
)
const partiallySelected = computed(
  () => selectedViewkeys.value.size > 0 && selectedViewkeys.value.size < items.value.length
)

function toggleSelectVideo(viewkey: string) {
  const next = new Set(selectedViewkeys.value)
  if (next.has(viewkey)) next.delete(viewkey)
  else next.add(viewkey)
  selectedViewkeys.value = next
}

function toggleSelectAll() {
  selectedViewkeys.value = allSelected.value
    ? new Set()
    : new Set(items.value.map((video) => video.viewkey))
}

function clearSelection() {
  selectedViewkeys.value = new Set()
}

const statCards = computed(() => [
  {
    id: 'all',
    kind: 'all',
    key: '',
    label: '总记录数',
    value: stats.value.total ?? 0,
    icon: Layers,
    iconBox: 'bg-brand/10 text-brand',
    active: filters.status === '' && filters.time_range === '',
    spanClass: '',
  },
  {
    id: 'uploaded',
    kind: 'status',
    key: 'uploaded',
    label: '已上传云端',
    value: stats.value.uploaded ?? 0,
    icon: CloudUpload,
    iconBox: 'bg-emerald-500/12 text-emerald-600 dark:text-emerald-400',
    active: filters.status === 'uploaded',
    spanClass: '',
  },
  {
    id: 'downloaded',
    kind: 'status',
    key: 'downloaded',
    label: '本地已下载',
    value: stats.value.downloaded ?? 0,
    icon: HardDriveDownload,
    iconBox: 'bg-secondary text-foreground',
    active: filters.status === 'downloaded',
    spanClass: '',
  },
  {
    id: 'baseline',
    kind: 'status',
    key: 'baseline',
    label: '仅基线去重',
    value: stats.value.baseline ?? 0,
    icon: Bookmark,
    iconBox: 'bg-zinc-500/12 text-zinc-600 dark:text-zinc-400',
    active: filters.status === 'baseline',
    spanClass: '',
  },
  {
    id: 'published_7d',
    kind: 'time_range',
    key: 'published_7d',
    label: '近 7 天发布',
    value: stats.value.published_7d ?? 0,
    icon: CalendarDays,
    iconBox: 'bg-amber-500/12 text-amber-600 dark:text-amber-400',
    active: filters.time_range === 'published_7d',
    spanClass: 'col-span-2 sm:col-span-1',
  },
] as const)

const uploaderOptions = computed(() => {
  const list = facets.value.uploaders || []
  const opts = [
    { label: '全部上传者', value: '' },
    ...list.map((u) => ({
      label: facets.value.uploader_labels?.[u] || u,
      value: u,
    })),
  ]
  if (filters.uploader && !list.includes(filters.uploader)) {
    const matched = list.find((u) => u.toLowerCase() === filters.uploader.toLowerCase())
    if (!matched) {
      opts.push({
        label: facets.value.uploader_labels?.[filters.uploader] || filters.uploader,
        value: filters.uploader,
      })
    }
  }
  return opts
})

const statusOptions = [
  { label: '全部状态', value: '' },
  { label: '已上传云端', value: 'uploaded' },
  { label: '本地已下载', value: 'downloaded' },
  { label: '仅基线去重', value: 'baseline' },
] as const

const qualityOptions = computed(() => [
  { label: '全部画质', value: '' },
  ...(facets.value.qualities || []).map((q) => ({ label: q, value: q })),
])

let debounceTimer: Timer | null = null
let historyRefreshTimer: Timer | null = null
let loadingTimer: Timer | null = null
let fetchingTimer: Timer | null = null
let prefetchTimer: Timer | null = null
let uploaderPrefetchTimer: Timer | null = null
let reqSeq = 0
let activatedOnce = false
let routeActive = false
let syncingOwnHistoryCache = false
let activeAbortController: AbortController | null = null
let lastApplied: { key: string; revision: number; loadedAt: number } | null = initialHydratedList
  ? { key: initialQueryKey, revision: store.historyRevision, loadedAt: store.historyLoadedAt || Date.now() }
  : null

function currentQueryCacheKey(overrides: Partial<Pick<VideoFilters, 'site' | 'uploader' | 'page'>> = {}) {
  return buildHistoryQueryKey({
    site: overrides.site ?? filters.site,
    search: filters.search,
    uploader: overrides.uploader ?? filters.uploader,
    status: filters.status,
    quality: filters.quality,
    time_range: filters.time_range,
    sort_by: filters.sort_by,
    page: overrides.page ?? filters.page,
    page_size: filters.page_size,
  })
}

function cancelUploaderPrefetchTimer() {
  clearTimeout(uploaderPrefetchTimer ?? undefined)
  uploaderPrefetchTimer = null
}

function cancelAllPrefetches(keepKey?: string) {
  clearTimeout(prefetchTimer ?? undefined)
  prefetchTimer = null
  cancelUploaderPrefetchTimer()
  cancelHistoryPrefetches({ keepKey })
}

function invalidateQueryCache() {
  clearTimeout(prefetchTimer ?? undefined)
  prefetchTimer = null
  cancelUploaderPrefetchTimer()
  invalidateHistoryCaches()
}

function applyMetaCache(site: VideoFilters['site']): boolean {
  const hit = readHistoryMetaCache(site)
  if (!hit) return false
  facets.value = hit.facets
  stats.value = hit.stats
  statsSite.value = site
  if (filters.uploader) {
    const matchedUploader = (hit.facets.uploaders || []).find(
      (u) => u.toLowerCase() === filters.uploader.toLowerCase(),
    )
    if (matchedUploader && matchedUploader !== filters.uploader) {
      filters.uploader = matchedUploader
      syncHistoryQueryToUrl()
    }
  }
  return true
}

function prefetchPage(targetPage: number) {
  if (targetPage < 1 || targetPage > totalPages.value || targetPage === filters.page) return
  prefetchHistoryQuery(
    {
      site: filters.site,
      search: filters.search,
      uploader: filters.uploader,
      status: filters.status,
      quality: filters.quality,
      time_range: filters.time_range,
      sort_by: filters.sort_by,
      page: targetPage,
      page_size: filters.page_size,
      include_meta: false,
    },
    'page',
  )
}

function scheduleUploaderPrefetch(targetUploader: string) {
  cancelUploaderPrefetchTimer()
  if (!routeActive || !hasLoadedMeta()) return
  if (targetUploader.trim().toLowerCase() === filters.uploader.trim().toLowerCase()) return
  const query = {
    site: filters.site,
    search: filters.search,
    uploader: targetUploader,
    status: filters.status,
    quality: filters.quality,
    time_range: filters.time_range,
    sort_by: filters.sort_by,
    page: 1,
    page_size: filters.page_size,
    include_meta: false,
  }
  const key = buildHistoryQueryKey(query)
  if (readHistoryQueryCache(key) || getInflightHistoryPrefetch(key)) return
  uploaderPrefetchTimer = setTimeout(() => {
    uploaderPrefetchTimer = null
    if (!routeActive) return
    prefetchHistoryQuery(query, 'hover')
  }, 90)
}

function scheduleAdjacentPrefetch() {
  if (!routeActive) return
  clearTimeout(prefetchTimer ?? undefined)
  if (filters.search.trim()) return
  prefetchTimer = setTimeout(() => {
    prefetchTimer = null
    if (filters.search.trim()) return
    if (filters.page < totalPages.value) {
      prefetchPage(filters.page + 1)
    }
    if (filters.page > 1) {
      prefetchPage(filters.page - 1)
    }
  }, 45)
}

function hasLoadedMeta() {
  return statsSite.value === filters.site
}

function warmDeleteRowPopover(viewkey: string) {
  if (activeDeleteKey.value !== viewkey) {
    deletePopoverDefaultOpen.value = false
    activeDeleteKey.value = viewkey
  }
}

function openDeleteRowPopoverNow(viewkey: string) {
  deleteLocalSingle.value = false
  deletePopoverDefaultOpen.value = true
  activeDeleteKey.value = viewkey
}

function isDefaultFilters() {
  return isDefaultHistoryQuery(filters) && filters.page_size === store.historyPageSize
}

function applyVideoList(nextItems: VideoRecord[], nextTotal: number, page?: number) {
  if (page && page !== filters.page) {
    filters.page = page
    syncHistoryQueryToUrl()
  }
  lastApplied = { key: currentQueryCacheKey(), revision: store.historyRevision, loadedAt: Date.now() }
  hasLoadedList.value = true
  items.value = nextItems
  total.value = nextTotal
  if (isDefaultFilters()) {
    store.setHistoryViewCache(null)
  } else {
    store.setHistoryViewCache({
      key: currentQueryCacheKey(),
      page: filters.page,
      total: nextTotal,
      page_size: filters.page_size,
      items: [...nextItems],
    })
  }
  if (selectedViewkeys.value.size > 0) {
    const visibleKeys = new Set(nextItems.map((video) => video.viewkey))
    const kept = Array.from(selectedViewkeys.value).filter((key) => visibleKeys.has(key))
    if (kept.length !== selectedViewkeys.value.size) {
      selectedViewkeys.value = new Set(kept)
    }
  }
}

async function loadVideos({ silent = false, includeMeta = true, useCache = false } = {}) {
  if (!routeActive) return
  // A load interrupted by deactivation must be retried on the next activation.
  lastApplied = null
  clearTimeout(historyRefreshTimer ?? undefined)
  historyRefreshTimer = null
  if (useCache && !hasLoadedMeta()) {
    applyMetaCache(filters.site)
  }
  const effectiveIncludeMeta = includeMeta || !hasLoadedMeta()
  const cacheKey = currentQueryCacheKey()
  const revision = store.historyRevision
  const isCurrentQuery = (seq: number) => seq === reqSeq && revision === store.historyRevision && cacheKey === currentQueryCacheKey()
  if (useCache) {
    if (!effectiveIncludeMeta) {
      const hit = readHistoryQueryCache(cacheKey)
      if (hit) {
        if (activeAbortController) {
          activeAbortController.abort()
          activeAbortController = null
        }
        ++reqSeq
        clearTimeout(loadingTimer ?? undefined)
        clearTimeout(fetchingTimer ?? undefined)
        applyVideoList(hit.items, hit.total, hit.page)
        loading.value = false
        fetching.value = false
        scheduleAdjacentPrefetch()
        return
      }
    }

    const pending = getInflightHistoryPrefetch(cacheKey)
    if (pending && (!effectiveIncludeMeta || pending.includesMeta)) {
      if (activeAbortController) {
        activeAbortController.abort()
        activeAbortController = null
      }
      const seq = ++reqSeq
      clearTimeout(loadingTimer ?? undefined)
      clearTimeout(fetchingTimer ?? undefined)
      if (!silent) {
        fetchingTimer = setTimeout(() => {
          if (seq === reqSeq) fetching.value = true
        }, 120)
      }
      const prefetched = await pending.promise
      if (seq !== reqSeq) return
      clearTimeout(loadingTimer ?? undefined)
      clearTimeout(fetchingTimer ?? undefined)
      if (!isCurrentQuery(seq)) {
        fetching.value = false
        loading.value = false
        return
      }
      if (prefetched) {
        if (pending.includesMeta) {
          applyMetaCache(filters.site)
        }
        applyVideoList(prefetched.items, prefetched.total, prefetched.page)
        loading.value = false
        fetching.value = false
        scheduleAdjacentPrefetch()
        return
      }
      fetching.value = false
    }
  }

  if (activeAbortController) {
    activeAbortController.abort()
  }
  const controller = new AbortController()
  activeAbortController = controller

  const seq = ++reqSeq
  clearTimeout(loadingTimer ?? undefined)
  clearTimeout(fetchingTimer ?? undefined)
  if (!silent && items.value.length === 0) {
    loadingTimer = setTimeout(() => {
      if (seq === reqSeq) loading.value = true
    }, 100)
  } else if (!silent) {
    fetchingTimer = setTimeout(() => {
      if (seq === reqSeq) fetching.value = true
    }, 100)
  }
  try {
    const query = { ...filters, include_meta: effectiveIncludeMeta }
    const res = await api.listVideos(query, { signal: controller.signal })
    if (!isCurrentQuery(seq)) return
    const nextItems = res.items || []
    const nextTotal = res.total || 0
    applyVideoList(nextItems, nextTotal, res.page)
    writeHistoryQueryCache(currentQueryCacheKey(), nextItems, nextTotal, res.page)
    if (res.facets) {
      facets.value = res.facets
      if (filters.uploader) {
        const matchedUploader = (res.facets.uploaders || []).find(
          (u) => u.toLowerCase() === filters.uploader.toLowerCase()
        )
        if (matchedUploader && matchedUploader !== filters.uploader) {
          filters.uploader = matchedUploader
          syncHistoryQueryToUrl()
        }
      }
    }
    if (res.stats) {
      stats.value = res.stats
      statsSite.value = filters.site
    }
    if (res.stats && res.facets) {
      writeHistoryMetaCache(filters.site, res.stats, res.facets)
    }
    if (isDefaultFilters() && res.facets && res.stats) {
      syncingOwnHistoryCache = true
      try {
        store.setHistoryCache(res)
      } finally {
        syncingOwnHistoryCache = false
      }
    }
    scheduleAdjacentPrefetch()
  } catch (err: unknown) {
    if (typeof err === 'object' && err !== null && 'name' in err && err.name === 'AbortError') return
    if (isCurrentQuery(seq)) {
      hasLoadedList.value = true
      store.notify(getErrorMessage(err), 'error')
    }
  } finally {
    if (activeAbortController === controller) {
      activeAbortController = null
    }
    if (seq === reqSeq) {
      clearTimeout(loadingTimer ?? undefined)
      clearTimeout(fetchingTimer ?? undefined)
      loading.value = false
      fetching.value = false
    }
  }
}

function buildHistoryRouteQuery(): Record<string, string> {
  const q: Record<string, string> = {}
  if (filters.site) q.site = filters.site
  if (filters.uploader) q.uploader = filters.uploader
  if (filters.status) q.status = filters.status
  if (filters.quality) q.quality = filters.quality
  if (filters.time_range) q.time_range = filters.time_range
  if (filters.search.trim()) q.q = filters.search.trim()
  if (filters.sort_by && filters.sort_by !== 'activity') q.sort = filters.sort_by
  if (filters.page > 1) q.page = String(filters.page)
  return q
}

function historyQueriesEqual(a: Record<string, string>, b: Record<string, string>) {
  const keysA = Object.keys(a)
  const keysB = Object.keys(b)
  if (keysA.length !== keysB.length) return false
  return keysA.every((k) => String(a[k]) === String(b[k]))
}

function syncHistoryQueryToUrl() {
  if (route.name !== 'history') return
  const nextQuery = buildHistoryRouteQuery()
  const currentRaw: Record<string, string> = {}
  for (const [k, v] of Object.entries(route.query || {})) {
    const s = firstQueryStr(v)
    if (s) currentRaw[k] = s
  }
  if (historyQueriesEqual(nextQuery, currentRaw)) return
  router.replace({ name: 'history', query: nextQuery }).catch(() => {})
}

function triggerSearch() {
  filters.page = 1
  cancelAllPrefetches()
  clearTimeout(debounceTimer ?? undefined)
  debounceTimer = setTimeout(() => {
    syncHistoryQueryToUrl()
    loadVideos({ includeMeta: false, useCache: true })
  }, 180)
}

function changeFilter() {
  filters.page = 1
  const keepKey = currentQueryCacheKey()
  cancelAllPrefetches(keepKey)
  clearTimeout(debounceTimer ?? undefined)
  syncHistoryQueryToUrl()
  loadVideos({ includeMeta: false, useCache: true })
}

function changeSiteFilter() {
  filters.uploader = ''
  filters.page = 1
  const keepKey = currentQueryCacheKey()
  cancelAllPrefetches(keepKey)
  clearTimeout(debounceTimer ?? undefined)
  syncHistoryQueryToUrl()
  const metaHit = applyMetaCache(filters.site)
  loadVideos({ includeMeta: !metaHit, useCache: metaHit })
}

function changePageSize(value: string) {
  if (Number(value) === filters.page_size || !store.setHistoryPageSize(value)) return
  filters.page_size = store.historyPageSize
  filters.page = 1
  clearSelection()
  cancelAllPrefetches()
  clearTimeout(debounceTimer ?? undefined)
  syncHistoryQueryToUrl()
  loadVideos({ includeMeta: false, useCache: true })
}

let sortBeforeTimeRange: VideoFilters['sort_by'] | null = null

function changeSortBy() {
  sortBeforeTimeRange = null
  changeFilter()
}

function changeTimeRange() {
  if (filters.time_range === 'published_7d' || filters.time_range === 'published_30d') {
    if (sortBeforeTimeRange === null) sortBeforeTimeRange = filters.sort_by
    filters.sort_by = 'published'
  } else if (filters.time_range === 'activity_7d') {
    if (sortBeforeTimeRange === null) sortBeforeTimeRange = filters.sort_by
    filters.sort_by = 'activity'
  } else if (sortBeforeTimeRange !== null) {
    filters.sort_by = sortBeforeTimeRange
    sortBeforeTimeRange = null
  }
  changeFilter()
}

function selectStatCard(card: typeof statCards.value[number]) {
  if (card.kind === 'all') {
    if (filters.status === '' && filters.time_range === '') return
    filters.status = ''
    if (filters.time_range !== '') {
      filters.time_range = ''
      filters.sort_by = sortBeforeTimeRange ?? 'activity'
      sortBeforeTimeRange = null
    }
  } else if (card.kind === 'time_range') {
    if (filters.time_range === card.key) {
      filters.time_range = ''
      filters.sort_by = sortBeforeTimeRange ?? 'activity'
      sortBeforeTimeRange = null
    } else {
      if (sortBeforeTimeRange === null) sortBeforeTimeRange = filters.sort_by
      filters.time_range = card.key
      filters.sort_by = 'published'
    }
  } else {
    filters.status = filters.status === card.key ? '' : card.key
  }
  changeFilter()
}

function goPage(p: number) {
  if (p < 1 || p > totalPages.value || p === filters.page) return
  activeDeleteKey.value = ''
  deletePopoverDefaultOpen.value = false
  filters.page = p
  syncHistoryQueryToUrl()
  loadVideos({ includeMeta: false, useCache: true })
}

function openPlayback(video: VideoRecord, event: MouseEvent) {
  playbackTrigger = event.currentTarget as HTMLElement | null
  playingVideo.value = video
}

async function closePlayback() {
  const trigger = playbackTrigger
  playingVideo.value = null
  playbackTrigger = null
  await nextTick()
  if (trigger?.isConnected) trigger.focus({ preventScroll: true })
}

async function handleRedownload(v: VideoRecord) {
  try {
    const res = await api.redownloadVideo(v.viewkey)
    store.notify(`已创建重下任务 #${res.job.id}`, 'success')
    await store.refreshJobs()
    router.push({ name: 'jobs' })
  } catch (err: unknown) {
    store.notify(getErrorMessage(err), 'error')
  }
}

async function handleDelete(v: VideoRecord) {
  try {
    const res = await api.deleteVideo(v.viewkey, deleteLocalSingle.value)
    deleteLocalSingle.value = false
    store.notify(
      res?.deleted_local_file ? '已删除去重记录及本地视频文件' : '已从去重库删除记录',
      'info'
    )
    invalidateQueryCache()
    await loadVideos({ silent: true, includeMeta: true })
  } catch (err: unknown) {
    store.notify(getErrorMessage(err), 'error')
  }
}

async function handleBatchDelete() {
  const viewkeys = Array.from(selectedViewkeys.value)
  if (viewkeys.length === 0 || batchDeleting.value) return
  batchDeleting.value = true
  try {
    const res = await api.batchDeleteVideos(viewkeys, deleteLocalBatch.value)
    deleteLocalBatch.value = false
    const fileNote = res.deleted_files_count > 0 ? `（含 ${res.deleted_files_count} 个本地视频文件）` : ''
    const skipped = res.skipped_active_count || 0
    store.notify(`已从去重库删除 ${res.deleted_count} 条记录${fileNote}${skipped ? `，跳过 ${skipped} 条处理中记录` : ''}`, 'info')
    clearSelection()
    invalidateQueryCache()
    await loadVideos({ silent: true, includeMeta: true })
  } catch (err: unknown) {
    store.notify(getErrorMessage(err), 'error')
  } finally {
    batchDeleting.value = false
  }
}

async function handleRefresh() {
  if (refreshing.value) return
  refreshing.value = true
  invalidateQueryCache()
  try {
    await Promise.all([loadVideos({ silent: true, includeMeta: true }), new Promise((r) => setTimeout(r, 400))])
  } finally {
    refreshing.value = false
  }
}

async function handleEnrichMetadata() {
  if (enriching.value || metadataCandidates.value <= 0) return
  enriching.value = true
  try {
    const res = await api.enrichBaselineMetadata(filters.site)
    store.notify(`已创建元数据补全任务 #${res.job.id}，共 ${res.count} 条`, 'success')
    await store.refreshJobs()
    router.push({ name: 'jobs' })
  } catch (err: unknown) {
    store.notify(getErrorMessage(err), 'error')
  } finally {
    enriching.value = false
  }
}

const overviewVideosSignature = computed(() => {
  const v = store.overview?.videos
  if (!v) return ''
  return `${v.total}|${v.uploaded}|${v.downloaded}|${v.baseline}|${v.published_7d ?? 0}`
})

watch(overviewVideosSignature, (next, prev) => {
  if (prev && next && next !== prev) {
    invalidateQueryCache()
  }
})

watch(() => store.historyRevision, () => {
  invalidateQueryCache()
  if (typeof document !== 'undefined' && document.visibilityState === 'hidden') return
  if (!routeActive || isDefaultFilters()) return
  clearTimeout(historyRefreshTimer ?? undefined)
  historyRefreshTimer = setTimeout(() => {
    historyRefreshTimer = null
    if (routeActive && !isDefaultFilters()) void loadVideos({ silent: true, includeMeta: true })
  }, 180)
})

watch(
  () => store.historyCache,
  (val) => {
    if (syncingOwnHistoryCache) return
    invalidateQueryCache()
    if (!val) return
    if (val.stats && val.facets) {
      writeHistoryMetaCache('', val.stats, val.facets)
      writeHistoryQueryCache(
        buildHistoryQueryKey({
          site: '',
          search: '',
          uploader: '',
          status: '',
          quality: '',
          time_range: '',
          sort_by: 'activity',
          page: 1,
          page_size: Number(val.page_size || store.historyPageSize),
        }),
        [...val.items],
        val.total,
      )
    }
    if (!isDefaultFilters() || Number(val.page_size || 30) !== filters.page_size) return
    applyVideoList([...val.items], val.total)
    facets.value = {
      uploaders: [...(val.facets?.uploaders || [])],
      uploader_labels: { ...(val.facets?.uploader_labels || {}) },
      qualities: [...(val.facets?.qualities || [])],
    }
    stats.value = Object.assign(
      { published_7d: 0 },
      val.stats || { total: 0, uploaded: 0, downloaded: 0, baseline: 0 }
    )
    statsSite.value = ''
  },
  { flush: 'sync' },
)

function applyRouteQueryFilters() {
  const parsed = parseHistoryRouteQuery(route.query)
  const exactUploader = parsed.uploader
    ? (facets.value.uploaders || []).find((u) => u.toLowerCase() === parsed.uploader.toLowerCase()) ||
      parsed.uploader
    : ''
  const next = { ...parsed, uploader: exactUploader }
  const siteChanged = filters.site !== next.site
  const changed =
    siteChanged ||
    filters.search.trim() !== next.search.trim() ||
    filters.uploader !== next.uploader ||
    filters.status !== next.status ||
    filters.quality !== next.quality ||
    filters.time_range !== next.time_range ||
    filters.sort_by !== next.sort_by ||
    filters.page !== next.page

  if (!changed) return { changed: false, siteChanged: false }
  filters.site = next.site
  filters.search = next.search
  filters.uploader = next.uploader
  filters.status = next.status
  filters.quality = next.quality
  filters.time_range = next.time_range
  filters.sort_by = next.sort_by
  filters.page = next.page
  sortBeforeTimeRange = null
  return { changed: true, siteChanged }
}

watch(
  () => [route.name, route.fullPath],
  ([name]) => {
    if (name !== 'history' || !activatedOnce || !routeActive) return
    const { changed, siteChanged } = applyRouteQueryFilters()
    if (!changed) return
    clearTimeout(debounceTimer ?? undefined)
    const keepKey = currentQueryCacheKey()
    cancelAllPrefetches(keepKey)
    const metaHit = !siteChanged ? hasLoadedMeta() : applyMetaCache(filters.site)
    loadVideos({ silent: false, includeMeta: !metaHit, useCache: true })
  }
)

onViewActivated(() => {
  updateDesktopLayout()
  desktopMedia?.addEventListener('change', updateDesktopLayout)
  if (typeof document !== 'undefined') {
    document.addEventListener?.('visibilitychange', handleHistoryVisibilityChange)
  }
  routeActive = true
  scheduleFullMobileItems()
  const staleMs = store.wsConnected ? 30_000 : 5_000
  const { changed } = applyRouteQueryFilters()
  if (changed) {
    activatedOnce = true
    const keepKey = currentQueryCacheKey()
    cancelAllPrefetches(keepKey)
    const metaHit = hasLoadedMeta() || applyMetaCache(filters.site)
    loadVideos({ silent: false, includeMeta: !metaHit, useCache: true })
    return
  }
  if (!activatedOnce) {
    activatedOnce = true
    if (!isDefaultFilters()) {
      const keepKey = currentQueryCacheKey()
      cancelAllPrefetches(keepKey)
      const metaHit = hasLoadedMeta() || applyMetaCache(filters.site)
      loadVideos({ silent: initialHydratedList, includeMeta: !metaHit, useCache: !initialHydratedList })
      return
    }
    if (store.hydratedFromCache) {
      if (store.hasRouteCache('history')) {
        scheduleAdjacentPrefetch()
      } else if (store.historyDirty) {
        if (isDefaultFilters()) void store.ensureHistory()
        else loadVideos({ silent: initialHydratedList, includeMeta: true })
      }
      return
    }
    if (!store.hasRouteCache('history')) {
      if (store.historyDirty && store.historyCache !== null) void store.ensureHistory()
      else loadVideos({ silent: false, includeMeta: true })
    } else if (Date.now() - store.historyLoadedAt > staleMs) {
      loadVideos({ silent: true, includeMeta: true })
    } else {
      scheduleAdjacentPrefetch()
    }
    return
  }
  const applied = lastApplied
  const appliedMatchesCurrent =
    applied !== null &&
    applied.key === currentQueryCacheKey() &&
    applied.revision === store.historyRevision
  if (!isDefaultFilters()) {
    if (!applied || !appliedMatchesCurrent || Date.now() - applied.loadedAt > staleMs) {
      void loadVideos({ silent: items.value.length > 0, includeMeta: true })
    }
    return
  }
  if (!appliedMatchesCurrent || !store.hasRouteCache('history') || Date.now() - store.historyLoadedAt > staleMs) {
    if (store.historyDirty && store.historyCache !== null) void store.ensureHistory()
    else loadVideos({ silent: items.value.length > 0, includeMeta: true })
  }
})

function handleHistoryVisibilityChange() {
  if (typeof document === 'undefined' || document.visibilityState === 'hidden' || !routeActive) return
  const applied = lastApplied
  const needsRefresh =
    applied === null ||
    applied.key !== currentQueryCacheKey() ||
    applied.revision !== store.historyRevision
  if (!needsRefresh) return
  if (isDefaultFilters()) {
    void store.ensureHistory()
  } else {
    void loadVideos({ silent: items.value.length > 0, includeMeta: true })
  }
}

function stopHistoryRequests() {
  desktopMedia?.removeEventListener('change', updateDesktopLayout)
  if (typeof document !== 'undefined') {
    document.removeEventListener?.('visibilitychange', handleHistoryVisibilityChange)
  }
  cancelMobileHydrate?.()
  cancelMobileHydrate = null
  routeActive = false
  ++reqSeq
  clearTimeout(debounceTimer ?? undefined)
  clearTimeout(historyRefreshTimer ?? undefined)
  historyRefreshTimer = null
  clearTimeout(loadingTimer ?? undefined)
  clearTimeout(fetchingTimer ?? undefined)
  cancelAllPrefetches()
  activeAbortController?.abort()
  activeAbortController = null
  fetching.value = false
  loading.value = false
}

onUnmounted(stopHistoryRequests)

onViewDeactivated(() => {
  stopHistoryRequests()
  playingVideo.value = null
  playbackTrigger = null
})
</script>

<template>
  <div class="space-y-4 sm:space-y-6">
    <!-- Page Header with tinted section icon -->
    <div class="flex flex-wrap items-center justify-between gap-3 sm:gap-4">
      <div class="flex items-start sm:items-center gap-3 sm:gap-3.5 min-w-0">
        <div
          class="mt-0.5 sm:mt-0 w-9 h-9 sm:w-10 sm:h-10 rounded-xl bg-brand/10 text-brand flex items-center justify-center shrink-0 ring-1 ring-brand/15"
        >
          <Database class="w-4 h-4 sm:w-5 sm:h-5" />
        </div>
        <div class="min-w-0">
          <h1 class="text-lg sm:text-xl font-bold tracking-tight text-foreground">历史记录</h1>
          <p class="text-xs sm:text-sm text-muted-foreground mt-0.5">
            统一 SQLite 视频去重索引库，点击统计卡片可快速筛选对应状态或近 7 天新片
          </p>
        </div>
      </div>
      <ConfirmPopover
        :title="`补全 ${metadataScope} 的 ${metadataCandidates} 条基线视频的画质和大小？`"
        description="会解析视频详情并用 Range 请求读取媒体大小，不会下载视频文件。记录较多时可能需要数分钟。"
        confirm-text="开始补全"
        @confirm="handleEnrichMetadata"
      >
        <Button
          variant="outline"
          size="sm"
          class="border-brand/25 bg-brand/5 text-brand hover:bg-brand/10 w-full sm:w-auto"
          :disabled="enriching || metadataCandidates <= 0"
        >
          <Loader2 v-if="enriching" class="w-3.5 h-3.5 animate-spin" />
          <Sparkles v-else class="w-3.5 h-3.5" />
          {{ enriching ? '提交中...' : '补全基线元数据' }}
          <Badge v-if="metadataCandidates > 0" variant="secondary" class="px-1.5 py-0 text-[10px]">
            {{ metadataCandidates }}
          </Badge>
        </Button>
      </ConfirmPopover>
    </div>

    <!-- Interactive Semantic KPI Cards (inspired by rust-srec Pipeline Statistics) -->
    <div>
      <div class="flex overflow-x-auto no-scrollbar -mx-3.5 px-3.5 py-1.5 -my-1.5 sm:mx-0 sm:px-0 sm:py-0 sm:my-0 sm:overflow-visible sm:grid sm:grid-cols-3 lg:grid-cols-5 gap-2 sm:gap-3.5">
        <button
          v-for="card in statCards"
          :key="card.id"
          type="button"
          :class="[
            'text-left rounded-2xl border bg-card min-w-[106px] shrink-0 sm:min-w-0 p-2.5 sm:p-4 shadow-[var(--card-shadow)] transition-all duration-200 cursor-pointer focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-brand/30',
            card.active
              ? 'border-brand/45 ring-2 ring-brand/12'
              : 'border-border hover:border-foreground/20',
          ]"
          @click="selectStatCard(card)"
        >
          <div class="flex items-center justify-between gap-2">
            <span class="text-[11px] sm:text-xs font-medium text-muted-foreground whitespace-nowrap">{{ card.label }}</span>
            <span :class="['w-6 h-6 sm:w-8 sm:h-8 rounded-full flex items-center justify-center shrink-0', card.iconBox]">
              <component :is="card.icon" class="w-3 h-3 sm:w-4 sm:h-4" />
            </span>
          </div>
          <div class="mt-1.5 sm:mt-2.5 text-lg sm:text-2xl font-bold tracking-tight text-foreground tabular-nums">
            {{ card.value }}
          </div>
        </button>
      </div>
    </div>

    <!-- Filter Bar + Elevated DataTable / Mobile Card List -->
    <div class="space-y-3">
      <div class="flex flex-col md:flex-row md:flex-wrap md:items-center gap-2">
        <div class="flex items-center gap-2 w-full md:contents">
          <div class="relative flex-1 min-w-0 md:min-w-[200px]">
            <span class="pointer-events-none absolute inset-y-0 left-3 flex items-center">
              <Loader2 v-if="fetching" class="w-3.5 h-3.5 text-brand animate-spin" />
              <Search v-else class="w-3.5 h-3.5 text-muted-foreground" />
            </span>
            <Input
              v-model="filters.search"
              placeholder="搜索标题、Viewkey 或上传者..."
              class="pl-8"
              @update:model-value="triggerSearch"
            />
          </div>
          <Button
            v-if="!isDesktop"
            variant="outline"
            size="sm"
            :aria-expanded="mobileFiltersOpen"
            :class="[
              'h-10 px-3 shrink-0 gap-1.5',
              mobileFiltersOpen || activeFilterCount > 0 ? 'border-brand/40 bg-brand/8 text-brand' : '',
            ]"
            @click="toggleMobileFilters"
          >
            <SlidersHorizontal class="w-3.5 h-3.5" />
            <span>筛选</span>
            <span
              v-if="activeFilterCount > 0"
              class="inline-flex h-4 min-w-4 items-center justify-center rounded-full bg-brand px-1 text-[10px] font-semibold text-brand-foreground tabular-nums"
            >
              {{ activeFilterCount }}
            </span>
          </Button>
          <Button v-if="!isDesktop" variant="outline" size="icon" class="h-10 w-10 shrink-0" title="刷新" @click="handleRefresh">
            <RefreshCw :class="['w-3.5 h-3.5', refreshing ? 'animate-spin text-brand' : '']" />
          </Button>
        </div>

        <div
          v-if="isDesktop || mobileFiltersMounted"
          v-show="isDesktop || mobileFiltersOpen"
          class="grid grid-cols-2 gap-2 md:contents"
        >
          <Select
            v-model="filters.site"
            :options="siteOptions"
            class="w-full md:w-28"
            aria-label="筛选站点"
            @change="changeSiteFilter"
          />
          <Select
            v-model="filters.uploader"
            :options="uploaderOptions"
            class="w-full md:w-40"
            @change="changeFilter"
            @option-hover="scheduleUploaderPrefetch"
            @open-change="(isOpen) => { if (!isOpen) cancelUploaderPrefetchTimer() }"
          />
          <Select
            v-model="filters.status"
            :options="statusOptions"
            class="w-full md:w-32"
            @change="changeFilter"
          />
          <Select
            v-model="filters.time_range"
            :options="timeRangeOptions"
            class="w-full md:w-32"
            @change="changeTimeRange"
          />
          <Select
            v-model="filters.quality"
            :options="qualityOptions"
            class="w-full md:w-28"
            @change="changeFilter"
          />
          <Select
            v-model="filters.sort_by"
            :options="sortOptions"
            class="w-full md:w-32"
            @change="changeSortBy"
          />
          <div v-if="!isDesktop" class="col-span-2 flex items-center justify-between gap-2 pt-0.5">
            <label for="history-page-size-mobile" class="inline-flex items-center gap-2 text-xs text-muted-foreground">
              每页
              <Select
                id="history-page-size-mobile"
                :model-value="filters.page_size"
                :options="pageSizeOptions"
                class="w-24 h-9"
                @update:model-value="changePageSize"
              />
            </label>
            <Button
              v-if="activeFilterCount > 0"
              variant="ghost"
              size="xs"
              class="h-8 text-muted-foreground"
              @click="resetAllFilters"
            >
              <X class="w-3.5 h-3.5" />
              重置筛选
            </Button>
          </div>
        </div>

        <div v-if="isDesktop" class="contents">
          <label for="history-page-size" class="inline-flex items-center gap-2 text-xs text-muted-foreground">
            每页
            <Select
              id="history-page-size"
              :model-value="filters.page_size"
              :options="pageSizeOptions"
              class="w-24"
              @update:model-value="changePageSize"
            />
          </label>
          <template v-if="selectedCount > 0">
            <Badge variant="secondary" class="h-9 px-2.5 tabular-nums">已选 {{ selectedCount }}</Badge>
            <ConfirmPopover
              :title="`确定从去重库删除选中的 ${selectedCount} 条记录？`"
              description="删除后自动追更会重新视这些视频为未下载。"
              confirm-text="删除所选"
              @open-change="(val) => { if (val) deleteLocalBatch = false }"
              @confirm="handleBatchDelete"
            >
              <template v-if="selectedHasLocalFiles" #extra>
                <label class="flex items-center gap-2 text-xs leading-4 text-foreground cursor-pointer select-none">
                  <Checkbox v-model="deleteLocalBatch" />
                  <span>同时删除本地已下载的视频文件</span>
                </label>
              </template>
              <Button variant="destructive" size="sm" :disabled="batchDeleting">
                <Loader2 v-if="batchDeleting" class="w-3.5 h-3.5 animate-spin" />
                <Trash2 v-else class="w-3.5 h-3.5" />
                删除所选
              </Button>
            </ConfirmPopover>
          </template>
          <Button variant="outline" size="icon" class="h-9 w-9 shrink-0" title="刷新" @click="handleRefresh">
            <RefreshCw :class="['w-3.5 h-3.5', refreshing ? 'animate-spin text-brand' : '']" />
          </Button>
        </div>
      </div>

      <Card class="overflow-hidden">
        <!-- Mobile Card List (< md) -->
        <div v-if="!isDesktop">
          <div
            v-if="items.length > 0"
            class="px-3.5 py-2.5 border-b border-border bg-surface-subtle flex flex-wrap items-center justify-between gap-2 text-xs text-muted-foreground"
          >
            <label class="inline-flex items-center gap-2 cursor-pointer select-none">
              <Checkbox
                :model-value="allSelected"
                :indeterminate="partiallySelected"
                title="全选本页"
                @update:model-value="toggleSelectAll"
              />
              <span>{{ selectedCount > 0 ? `已选 ${selectedCount} 条` : '全选本页' }}</span>
            </label>
            <div v-if="selectedCount > 0" class="flex items-center gap-1.5">
              <Button variant="ghost" size="xs" class="h-7 text-muted-foreground" @click="clearSelection">
                取消
              </Button>
              <ConfirmPopover
                :title="`确定从去重库删除选中的 ${selectedCount} 条记录？`"
                description="删除后自动追更会重新视这些视频为未下载。"
                confirm-text="删除所选"
                @open-change="(val) => { if (val) deleteLocalBatch = false }"
                @confirm="handleBatchDelete"
              >
                <template v-if="selectedHasLocalFiles" #extra>
                  <label class="flex items-center gap-2 text-xs leading-4 text-foreground cursor-pointer select-none">
                    <Checkbox v-model="deleteLocalBatch" />
                    <span>同时删除本地已下载的视频文件</span>
                  </label>
                </template>
                <Button variant="destructive" size="xs" class="h-7" :disabled="batchDeleting">
                  <Loader2 v-if="batchDeleting" class="w-3.5 h-3.5 animate-spin" />
                  <Trash2 v-else class="w-3.5 h-3.5" />
                  删除所选
                </Button>
              </ConfirmPopover>
            </div>
            <span v-else class="tabular-nums text-[11px]">本页 {{ items.length }} 条</span>
          </div>

          <div v-if="loadingHistory && items.length === 0" class="py-12 text-center text-xs text-muted-foreground">
            <div class="inline-flex items-center justify-center gap-2 leading-none">
              <Loader2 class="w-4 h-4 animate-spin shrink-0 text-brand" />
              <span>加载中...</span>
            </div>
          </div>

          <div v-else-if="items.length === 0" class="py-14 text-center text-xs text-muted-foreground">
            暂无匹配的历史记录
          </div>

          <div
            v-else
            :class="['divide-y divide-border transition-opacity duration-150 history-list-contain', fetching ? 'opacity-65' : '']"
          >
            <div
              v-for="(v, idx) in renderedMobileItems"
              :key="`m-${v.viewkey}`"
              :class="['px-3.5 py-3 space-y-2', idx >= 6 && 'cv-deferred-history-card']"
            >
              <div class="flex items-start gap-2.5">
                <button
                  type="button"
                  role="checkbox"
                  :aria-checked="selectedViewkeys.has(v.viewkey)"
                  :title="`选择 ${v.viewkey}`"
                  :class="[
                    'touch-hit mt-0.5 inline-flex h-4 w-4 shrink-0 items-center justify-center rounded-[5px] border transition-colors cursor-pointer active:scale-90 focus-visible:outline-none focus-visible:ring-[3px] focus-visible:ring-foreground/15',
                    selectedViewkeys.has(v.viewkey)
                      ? 'border-primary bg-primary text-primary-foreground shadow-xs'
                      : 'border-input bg-card hover:border-foreground/40',
                  ]"
                  @click="toggleSelectVideo(v.viewkey)"
                >
                  <svg
                    v-if="selectedViewkeys.has(v.viewkey)"
                    viewBox="0 0 24 24"
                    fill="none"
                    stroke="currentColor"
                    stroke-width="2.5"
                    stroke-linecap="round"
                    stroke-linejoin="round"
                    class="h-3 w-3"
                    aria-hidden="true"
                  >
                    <path d="M20 6 9 17l-5-5" />
                  </svg>
                </button>

                <div class="min-w-0 flex-1 space-y-1">
                  <div class="flex items-start justify-between gap-2">
                    <div class="text-[13px] font-medium text-foreground leading-snug line-clamp-2" :title="v.title">
                      {{ v.title || v.viewkey }}
                    </div>
                    <span class="inline-flex items-center gap-1 rounded-full border border-border bg-card/90 text-foreground px-2 py-0.5 text-[10px] font-medium whitespace-nowrap shrink-0">
                      <span :class="['w-1.5 h-1.5 rounded-full shrink-0', videoStatusMeta(v.status).dot]" />
                      {{ videoStatusMeta(v.status).label }}
                    </span>
                  </div>

                  <div class="flex flex-wrap items-center gap-x-1.5 gap-y-0.5 text-[11px] text-muted-foreground tabular-nums">
                    <SiteBadge :site="v.site" size="xs" />
                    <span v-if="v.uploader_display_name || v.uploader" class="font-medium text-foreground/80 truncate max-w-[140px]">
                      {{ v.uploader_display_name || v.uploader }}
                    </span>
                    <span v-if="v.uploader_display_name || v.uploader" class="opacity-40 select-none">·</span>
                    <span class="font-mono">{{ v.viewkey }}</span>
                    <template v-if="formatPublishedDate(v.published_at)">
                      <span class="opacity-40 select-none">·</span>
                      <span class="font-mono">{{ formatPublishedDate(v.published_at) }}</span>
                    </template>
                    <template v-if="formatVideoDuration(v.duration_seconds)">
                      <span class="opacity-40 select-none">·</span>
                      <span class="font-mono">{{ formatVideoDuration(v.duration_seconds) }}</span>
                    </template>
                  </div>
                </div>
              </div>

              <div class="flex flex-wrap items-center justify-between gap-2 pl-6">
                <div class="flex flex-wrap items-center gap-1.5 text-[11px] text-muted-foreground tabular-nums">
                  <span
                    v-if="v.quality"
                    class="inline-flex items-center rounded-full bg-secondary px-2 py-0.5 font-mono text-[10px] text-secondary-foreground"
                  >
                    {{ v.quality }}
                  </span>
                  <span
                    v-if="v.file_size > 0"
                    class="inline-flex items-center rounded-full border border-border bg-surface-subtle px-2 py-0.5 text-[10px] tabular-nums text-muted-foreground"
                  >
                    {{ formatBytes(v.file_size) }}
                  </span>
                  <span class="text-[10px] text-muted-foreground/80">
                    {{ formatDateTime(v.uploaded_at || v.downloaded_at || v.created_at) }}
                  </span>
                </div>

                <div class="inline-flex items-center gap-1 shrink-0 ml-auto">
                  <button
                    type="button"
                    class="inline-flex items-center justify-center h-8 w-8 rounded-lg bg-secondary text-secondary-foreground border border-transparent hover:border-brand/35 hover:bg-brand/12 hover:text-brand aria-expanded:border-brand/35 aria-expanded:bg-brand/12 aria-expanded:text-brand transition-colors cursor-pointer"
                    aria-label="在线播放"
                    aria-haspopup="dialog"
                    :aria-expanded="playingVideo?.viewkey === v.viewkey"
                    title="在线播放"
                    @click="openPlayback(v, $event)"
                  >
                    <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" class="w-3.5 h-3.5" aria-hidden="true">
                      <polygon points="6 3 20 12 6 21 6 3" />
                    </svg>
                  </button>
                  <a
                    :href="safeExternalVideoUrl(v.video_page_url, v.site, v.viewkey)"
                    target="_blank"
                    rel="noopener noreferrer"
                    class="inline-flex items-center justify-center h-8 w-8 rounded-lg text-muted-foreground hover:bg-accent hover:text-foreground transition-colors"
                    title="打开原网页"
                  >
                    <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" class="w-3.5 h-3.5" aria-hidden="true">
                      <path d="M15 3h6v6" /><path d="M10 14 21 3" /><path d="M18 13v6a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V8a2 2 0 0 1 2-2h6" />
                    </svg>
                  </a>
                  <button
                    type="button"
                    class="inline-flex items-center justify-center h-8 w-8 rounded-lg text-muted-foreground hover:text-brand hover:bg-brand/10 transition-colors cursor-pointer"
                    title="强制重新下载"
                    @click="handleRedownload(v)"
                  >
                    <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" class="w-3.5 h-3.5" aria-hidden="true">
                      <path d="M3 12a9 9 0 1 0 9-9 9.75 9.75 0 0 0-6.74 2.74L3 8" /><path d="M3 3v5h5" />
                    </svg>
                  </button>
                  <ConfirmPopover
                    v-if="activeDeleteKey === v.viewkey"
                    :title="`从去重库删除 [${v.viewkey}]？`"
                    description="删除后自动追更将重新视该视频为未下载。"
                    confirm-text="删除"
                    :default-open="deletePopoverDefaultOpen"
                    @open-change="(val) => { if (val) deleteLocalSingle = false; else deletePopoverDefaultOpen = false }"
                    @confirm="handleDelete(v)"
                  >
                    <template v-if="v.status === 'downloaded' || v.local_path" #extra>
                      <label class="flex items-center gap-2 text-xs leading-4 text-foreground cursor-pointer select-none">
                        <Checkbox v-model="deleteLocalSingle" />
                        <span>同时删除本地已下载的视频文件</span>
                      </label>
                    </template>
                    <button
                      type="button"
                      class="inline-flex items-center justify-center h-8 w-8 rounded-lg text-muted-foreground hover:text-red-500 hover:bg-red-500/10 transition-colors cursor-pointer"
                      title="删除去重记录"
                    >
                      <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" class="w-3.5 h-3.5" aria-hidden="true">
                        <path d="M3 6h18" /><path d="M19 6v14c0 1-1 2-2 2H7c-1 0-2-1-2-2V6" /><path d="M8 6V4c0-1 1-2 2-2h4c1 0 2 1 2 2v2" /><line x1="10" x2="10" y1="11" y2="17" /><line x1="14" x2="14" y1="11" y2="17" />
                      </svg>
                    </button>
                  </ConfirmPopover>
                  <button
                    v-else
                    type="button"
                    class="inline-flex items-center justify-center h-8 w-8 rounded-lg text-muted-foreground hover:text-red-500 hover:bg-red-500/10 transition-colors cursor-pointer"
                    title="删除去重记录"
                    @click="openDeleteRowPopoverNow(v.viewkey)"
                  >
                    <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" class="w-3.5 h-3.5" aria-hidden="true">
                      <path d="M3 6h18" /><path d="M19 6v14c0 1-1 2-2 2H7c-1 0-2-1-2-2V6" /><path d="M8 6V4c0-1 1-2 2-2h4c1 0 2 1 2 2v2" /><line x1="10" x2="10" y1="11" y2="17" /><line x1="14" x2="14" y1="11" y2="17" />
                    </svg>
                  </button>
                </div>
              </div>
            </div>
          </div>
        </div>

        <!-- Desktop DataTable (>= md) -->
        <div v-else class="overflow-x-auto">
          <table class="w-full min-w-[1140px] table-fixed text-left text-sm">
            <thead>
              <tr class="border-b border-border bg-surface-subtle text-xs font-medium text-muted-foreground whitespace-nowrap">
                <th class="h-11 pl-5 pr-2 w-12">
                  <Checkbox
                    :model-value="allSelected"
                    :indeterminate="partiallySelected"
                    title="全选本页"
                    @update:model-value="toggleSelectAll"
                  />
                </th>
                <th class="h-11 px-5">视频标题 / Viewkey</th>
                <th class="h-11 px-5 w-44">上传者</th>
                <th class="h-11 px-5 w-[104px]">画质</th>
                <th class="h-11 px-5 w-32">大小</th>
                <th class="h-11 px-5 w-36">状态</th>
                <th class="h-11 px-5 w-44">记录时间</th>
                <th class="h-11 px-5 w-44">操作</th>
              </tr>
            </thead>
            <tbody :class="['divide-y divide-border transition-opacity duration-150', fetching ? 'opacity-65' : '']">
              <tr v-if="loadingHistory && items.length === 0">
                <td colspan="8" class="py-12 text-center text-xs text-muted-foreground">
                  <div class="inline-flex items-center justify-center gap-2 leading-none">
                    <Loader2 class="w-4 h-4 animate-spin shrink-0 text-brand" />
                    <span>加载中...</span>
                  </div>
                </td>
              </tr>
              <tr v-else-if="items.length === 0">
                <td colspan="8" class="py-14 text-center text-xs text-muted-foreground">
                  暂无匹配的历史记录
                </td>
              </tr>
              <tr v-for="v in items" :key="v.viewkey" class="hover:bg-accent/50 transition-colors">
                <td class="pl-5 pr-2 py-3.5 w-12">
                  <button
                    type="button"
                    role="checkbox"
                    :aria-checked="selectedViewkeys.has(v.viewkey)"
                    :title="`选择 ${v.viewkey}`"
                    :class="[
                      'inline-flex h-4 w-4 shrink-0 align-middle items-center justify-center rounded-[5px] border transition-colors cursor-pointer active:scale-90 focus-visible:outline-none focus-visible:ring-[3px] focus-visible:ring-foreground/15',
                      selectedViewkeys.has(v.viewkey)
                        ? 'border-primary bg-primary text-primary-foreground shadow-xs'
                        : 'border-input bg-card hover:border-foreground/40',
                    ]"
                    @click="toggleSelectVideo(v.viewkey)"
                  >
                    <svg
                      v-if="selectedViewkeys.has(v.viewkey)"
                      viewBox="0 0 24 24"
                      fill="none"
                      stroke="currentColor"
                      stroke-width="2.5"
                      stroke-linecap="round"
                      stroke-linejoin="round"
                      class="h-3 w-3"
                      aria-hidden="true"
                    >
                      <path d="M20 6 9 17l-5-5" />
                    </svg>
                  </button>
                </td>
                <td class="px-5 py-3.5">
                  <div class="font-medium text-foreground truncate" :title="v.title">
                    {{ v.title || v.viewkey }}
                  </div>
                  <div class="flex items-center gap-1.5 text-[11px] font-mono text-muted-foreground mt-0.5 tabular-nums truncate">
                    <SiteBadge :site="v.site" size="xs" />
                    <span>{{ v.viewkey }}</span>
                    <template v-if="formatPublishedDate(v.published_at)">
                      <span class="opacity-45 select-none">·</span>
                      <span title="视频发布日期">{{ formatPublishedDate(v.published_at) }}</span>
                    </template>
                    <template v-if="formatVideoDuration(v.duration_seconds)">
                      <span class="opacity-45 select-none">·</span>
                      <span title="视频时长">{{ formatVideoDuration(v.duration_seconds) }}</span>
                    </template>
                  </div>
                </td>
                <td class="px-5 py-3.5 text-xs text-foreground/80 whitespace-nowrap">
                  <div class="truncate" :title="v.uploader_display_name || v.uploader">
                    {{ v.uploader_display_name || v.uploader || '—' }}
                  </div>
                </td>
                <td class="px-5 py-3.5 whitespace-nowrap">
                  <span
                    v-if="v.quality"
                    class="inline-flex items-center rounded-full bg-secondary px-2.5 py-0.5 font-mono text-[11px] text-secondary-foreground"
                  >
                    {{ v.quality }}
                  </span>
                  <span v-else class="text-xs text-muted-foreground">—</span>
                </td>
                <td class="px-5 py-3.5 whitespace-nowrap">
                  <span
                    v-if="v.file_size > 0"
                    class="inline-flex items-center rounded-full border border-border bg-surface-subtle px-2.5 py-0.5 text-[11px] tabular-nums text-muted-foreground"
                  >
                    {{ formatBytes(v.file_size) }}
                  </span>
                  <span v-else class="text-xs text-muted-foreground">—</span>
                </td>
                <td class="px-5 py-3.5 whitespace-nowrap">
                  <span class="inline-flex items-center gap-1.5 rounded-full border border-border bg-card/90 text-foreground px-2.5 py-0.5 text-xs font-medium whitespace-nowrap">
                    <span :class="['w-1.5 h-1.5 rounded-full shrink-0', videoStatusMeta(v.status).dot]" />
                    {{ videoStatusMeta(v.status).label }}
                  </span>
                </td>
                <td class="px-5 py-3.5 text-xs text-muted-foreground tabular-nums whitespace-nowrap">
                  {{ formatDateTime(v.uploaded_at || v.downloaded_at || v.created_at) }}
                </td>
                <td class="px-5 py-3.5 whitespace-nowrap">
                  <div class="inline-flex items-center gap-1.5">
                    <button
                      type="button"
                      class="inline-flex items-center justify-center h-7 w-7 rounded-lg bg-secondary text-secondary-foreground border border-transparent hover:border-brand/35 hover:bg-brand/12 hover:text-brand aria-expanded:border-brand/35 aria-expanded:bg-brand/12 aria-expanded:text-brand transition-colors cursor-pointer"
                      aria-label="在线播放"
                      aria-haspopup="dialog"
                      :aria-expanded="playingVideo?.viewkey === v.viewkey"
                      title="在线播放"
                      @click="openPlayback(v, $event)"
                    >
                      <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" class="w-3.5 h-3.5" aria-hidden="true">
                        <polygon points="6 3 20 12 6 21 6 3" />
                      </svg>
                    </button>
                    <a
                      :href="safeExternalVideoUrl(v.video_page_url, v.site, v.viewkey)"
                      target="_blank"
                      rel="noopener noreferrer"
                      class="inline-flex items-center justify-center h-7 w-7 rounded-lg text-muted-foreground hover:bg-accent hover:text-foreground transition-colors"
                      title="打开原网页"
                    >
                      <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" class="w-3.5 h-3.5" aria-hidden="true">
                        <path d="M15 3h6v6" /><path d="M10 14 21 3" /><path d="M18 13v6a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V8a2 2 0 0 1 2-2h6" />
                      </svg>
                    </a>
                    <button
                      type="button"
                      class="inline-flex items-center justify-center h-7 w-7 rounded-lg text-muted-foreground hover:text-brand hover:bg-brand/10 transition-colors cursor-pointer"
                      title="强制重新下载"
                      @click="handleRedownload(v)"
                    >
                      <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" class="w-3.5 h-3.5" aria-hidden="true">
                        <path d="M3 12a9 9 0 1 0 9-9 9.75 9.75 0 0 0-6.74 2.74L3 8" /><path d="M3 3v5h5" />
                      </svg>
                    </button>
                    <ConfirmPopover
                      v-if="activeDeleteKey === v.viewkey"
                      :title="`从去重库删除 [${v.viewkey}]？`"
                      description="删除后自动追更将重新视该视频为未下载。"
                      confirm-text="删除"
                      :default-open="deletePopoverDefaultOpen"
                      @open-change="(val) => { if (val) deleteLocalSingle = false; else deletePopoverDefaultOpen = false }"
                      @confirm="handleDelete(v)"
                    >
                      <template v-if="v.status === 'downloaded' || v.local_path" #extra>
                        <label class="flex items-center gap-2 text-xs leading-4 text-foreground cursor-pointer select-none">
                          <Checkbox v-model="deleteLocalSingle" />
                          <span>同时删除本地已下载的视频文件</span>
                        </label>
                      </template>
                      <button
                        type="button"
                        class="inline-flex items-center justify-center h-7 w-7 rounded-lg text-muted-foreground hover:text-red-500 hover:bg-red-500/10 transition-colors cursor-pointer"
                        title="删除去重记录"
                      >
                        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" class="w-3.5 h-3.5" aria-hidden="true">
                          <path d="M3 6h18" /><path d="M19 6v14c0 1-1 2-2 2H7c-1 0-2-1-2-2V6" /><path d="M8 6V4c0-1 1-2 2-2h4c1 0 2 1 2 2v2" /><line x1="10" x2="10" y1="11" y2="17" /><line x1="14" x2="14" y1="11" y2="17" />
                        </svg>
                      </button>
                    </ConfirmPopover>
                    <button
                      v-else
                      type="button"
                      class="inline-flex items-center justify-center h-7 w-7 rounded-lg text-muted-foreground hover:text-red-500 hover:bg-red-500/10 transition-colors cursor-pointer"
                      title="删除去重记录"
                      @pointerenter="warmDeleteRowPopover(v.viewkey)"
                      @focus="warmDeleteRowPopover(v.viewkey)"
                      @click="openDeleteRowPopoverNow(v.viewkey)"
                    >
                      <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" class="w-3.5 h-3.5" aria-hidden="true">
                        <path d="M3 6h18" /><path d="M19 6v14c0 1-1 2-2 2H7c-1 0-2-1-2-2V6" /><path d="M8 6V4c0-1 1-2 2-2h4c1 0 2 1 2 2v2" /><line x1="10" x2="10" y1="11" y2="17" /><line x1="14" x2="14" y1="11" y2="17" />
                      </svg>
                    </button>
                  </div>
                </td>
              </tr>
            </tbody>
          </table>
        </div>

        <!-- Pagination Bar -->
        <div class="px-3.5 sm:px-5 py-3 sm:py-3.5 border-t border-border bg-surface-subtle flex flex-wrap items-center justify-between gap-2 text-xs text-muted-foreground">
          <span v-if="loadingHistory && items.length === 0 && total === 0" class="tabular-nums">
            加载中 · 第 {{ filters.page }} 页
          </span>
          <span v-else class="tabular-nums">共 {{ total }} 条 · 第 {{ filters.page }} / {{ totalPages }} 页</span>
          <div class="flex items-center gap-1.5">
            <Button
              variant="outline"
              size="xs"
              class="h-8 sm:h-7"
              :disabled="filters.page <= 1"
              @pointerenter="prefetchPage(filters.page - 1)"
              @focus="prefetchPage(filters.page - 1)"
              @click="goPage(filters.page - 1)"
            >
              <ChevronLeft class="w-3.5 h-3.5" />
              上一页
            </Button>
            <Button
              variant="outline"
              size="xs"
              class="h-8 sm:h-7"
              :disabled="filters.page >= totalPages"
              @pointerenter="prefetchPage(filters.page + 1)"
              @focus="prefetchPage(filters.page + 1)"
              @click="goPage(filters.page + 1)"
            >
              下一页
              <ChevronRight class="w-3.5 h-3.5" />
            </Button>
          </div>
        </div>
      </Card>
    </div>

    <VideoPlaybackDialog v-if="playingVideo" :video="playingVideo" @close="closePlayback" />
  </div>
</template>

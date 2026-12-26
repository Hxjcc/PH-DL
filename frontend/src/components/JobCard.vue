<script setup lang="ts">
import { getErrorMessage } from '../utils/errors'
import { safeExternalVideoUrl } from '../utils/videoLinks'
import { computed, onBeforeUnmount, ref, watch } from 'vue'
import { onViewDeactivated } from '../composables/useViewActivation'
import {
  ChevronDown,
  ChevronLeft,
  ChevronRight,
  Square,
  RotateCcw,
  Download as DownloadIcon,
  Loader2,
  Trash2,
  RefreshCw,
  Zap,
  Search,
  Database,
  Sparkles,
  Link2,
  FileText,
  Heart,
  Bookmark,
  Clock,
  CloudUpload,
} from 'lucide-vue-next'
import { JOB_PAGINATION_THRESHOLD, useAppStore } from '../stores/app'
import { api } from '../api/client'
import type { JobItemRecord, JobItemStatus, JobRecord } from '../types/api'
import {
  avatarGradient,
  formatBytes,
  formatDateTime,
  formatSpeed,
  itemStatusMeta,
  jobStatusMeta,
} from '../utils/format'
import {
  buildItemStatusPills,
  buildItemStatusPillsFromCounts,
  computeJobLiveMetrics,
  filterJobItemsByStatus,
  jobItemErrorClass,
  resolveItemUploaderLabel,
  resolveJobVisual,
} from '../utils/jobMeta'
import { buildExportFilename } from '../utils/exportFilename'
import { scheduleAfterPaint } from '../utils/afterPaint'
import Card from './ui/Card.vue'
import Button from './ui/Button.vue'
import Checkbox from './ui/Checkbox.vue'
import ConfirmPopover from './ui/ConfirmPopover.vue'
import AnimatedCollapse from './ui/AnimatedCollapse.vue'
import Spinner from './ui/Spinner.vue'
import SiteBadge from './SiteBadge.vue'
import SoftAvatar from './SoftAvatar.vue'

const CATEGORY_ICONS = {
  download: DownloadIcon,
  link: Link2,
  file: FileText,
  refresh: RefreshCw,
  zap: Zap,
  search: Search,
  database: Database,
  rotate: RotateCcw,
  sparkles: Sparkles,
}

const props = withDefaults(defineProps<{
  job: JobRecord
  defaultExpanded?: boolean
  selectable?: boolean
  selected?: boolean
  focused?: boolean
  routeActive?: boolean
}>(), {
  defaultExpanded: false,
  selectable: false,
  selected: false,
  focused: false,
  routeActive: true,
})

const emit = defineEmits<{
  'toggle-select': [jobId: number]
  deleted: [jobId: number]
  activate: [jobId: number, expanded: boolean]
}>()

type JobVisual = ReturnType<typeof resolveJobVisual>
interface TransferProgress {
  phase: string
  doneText: string
  totalText: string
  isEstimatedTotal: boolean
  speedText: string
  pct: number
  hasProgress: boolean
}

const store = useAppStore()
const expanded = ref(props.defaultExpanded)
const loadingItems = ref(false)
const showSwitchLoading = ref(false)
const busyAction = ref(false)
const detailsMounted = ref(props.defaultExpanded)
const detailsSettled = ref(props.defaultExpanded)
const renderFullPage = ref(false)
let cancelFullPageRender: (() => void) | null = null
const itemsLoaded = ref(false)
const itemsLoadError = ref('')
const deletePopoverMounted = ref(false)
const deletePopoverDefaultOpen = ref(false)
const itemStatusFilter = ref('all')
const ITEMS_PER_PAGE = 50
const INITIAL_RENDER_ITEMS = 12
const SCROLL_VIEWPORT_ROWS = 9
const itemPage = ref(1)
const itemListScrollRef = ref<HTMLElement | null>(null)

const isActive = computed(() => ['queued', 'scanning', 'running'].includes(props.job.status))
const isCancelling = computed(() => isActive.value && store.isJobCancelling(props.job.id))
const tracksLiveProgress = computed(() => props.routeActive && !isCancelling.value && ['scanning', 'running'].includes(props.job.status))
const items = computed(() => store.jobItems[props.job.id] || [])
const itemMeta = computed(() => store.jobItemMeta[props.job.id] || null)
const shouldPaginate = computed(() => props.job.status === 'scanning' || itemMeta.value?.paginated ||
  Number(props.job.total_items || 0) > JOB_PAGINATION_THRESHOLD)
const isPaginated = computed(() => Boolean(itemMeta.value?.paginated))
const totalAllItems = computed(() => (itemMeta.value ? itemMeta.value.total_all : items.value.length))
const statusMeta = computed(() => jobStatusMeta(isCancelling.value ? 'cancelling' : props.job.status))

const visual = computed(() => resolveJobVisual(props.job, store.targetsCache || []))
const categoryIcon = computed(() => CATEGORY_ICONS[visual.value.category.icon] || DownloadIcon)
const liveMetrics = computed(() =>
  computeJobLiveMetrics(
    props.job,
    tracksLiveProgress.value ? store.liveProgress : null,
    isActive.value ? (itemMeta.value?.status_counts ?? store.jobItems[props.job.id]) : null,
    tracksLiveProgress.value ? store.scanStatus : null,
    { uploadExpected: Boolean(store.settingsCache?.uploader_enabled ?? store.overview?.uploader_enabled) },
  )
)

const showItemUploader = computed(() => {
  if (visual.value.avatars.length !== 1) return true
  const singleUser = (visual.value.avatars[0]?.username || '').toLowerCase()
  if (!singleUser) return true
  return visibleItems.value.some((it) => it.uploader && it.uploader.toLowerCase() !== singleUser)
})

const visibleItemUploaderMap = computed(() => {
  const map: Partial<Record<number, { label: string; isHandle: boolean }>> = Object.create(null)
  if (!showItemUploader.value) return map
  const targets = store.targetsCache || []
  const profileNames = props.job.params?.profile_names || {}
  for (const item of renderedItems.value) {
    if (item.uploader) {
      map[item.id] = resolveItemUploaderLabel(item, targets, profileNames)
    }
  }
  return map
})

function capsuleClass(cap: JobVisual['capsules'][number]) {
  if (cap.tone === 'emerald') {
    return 'border-emerald-500/25 bg-emerald-500/8 text-emerald-700 dark:text-emerald-300'
  }
  if (cap.tone === 'amber') {
    return 'border-amber-500/25 bg-amber-500/8 text-amber-700 dark:text-amber-300'
  }
  if (cap.tone === 'brand') {
    return 'border-brand/25 bg-brand/8 text-foreground'
  }
  return 'border-border/80 bg-surface-subtle text-muted-foreground'
}

function qualityBadgeClass(q: string | undefined) {
  const num = parseInt(String(q || ''), 10)
  if (num >= 2160) return 'border-amber-500/30 bg-amber-500/10 text-amber-700 dark:text-amber-300'
  if (num >= 1440) return 'border-sky-500/30 bg-sky-500/10 text-sky-700 dark:text-sky-300'
  return 'border-border/80 bg-secondary text-secondary-foreground'
}

const canRetry = computed(
  () => !isActive.value && (
    props.job.failed_items > 0 || props.job.status === 'cancelled' ||
    (['failed', 'partial_failed'].includes(props.job.status) && Boolean(props.job.error_message))
  )
)
const isMetadataJob = computed(() => props.job.kind === 'enrich_metadata')
const hasExportText = computed(() => props.job.has_export_text ?? Boolean(props.job.export_text))
// check_updates may carry export links from a scan, but it remains an update check task.
const isExportJob = computed(
  () => props.job.kind !== 'check_updates' && Boolean(props.job.params?.export_only || hasExportText.value)
)
const hasNoJobItems = computed(
  () =>
    isExportJob.value ||
    props.job.kind === 'check_updates' ||
    props.job.kind === 'baseline_sync'
)
const detailsOpen = computed(() => expanded.value)
const loadingFirstPage = computed<boolean>((wasLoading) => {
  // While leaving, keep the loader even if the request finishes and warms the cache.
  if (!expanded.value && detailsMounted.value) return wasLoading ?? false
  return loadingItems.value && totalAllItems.value === 0 && items.value.length === 0
})
// A finished task with a full viewport has a predictable toolbar, list and optional pager.
// Give the loading state the same layout key so a fast response doesn't restart the reveal.
const reserveListHeight = computed(() =>
  loadingFirstPage.value && !isActive.value && itemStatusFilter.value === 'all' &&
  itemPage.value === 1 && props.job.total_items >= SCROLL_VIEWPORT_ROWS
)
const detailsContentKey = computed(() => {
  if (loadingFirstPage.value && !reserveListHeight.value) return 'loading'
  if (itemsLoadError.value && totalAllItems.value === 0 && items.value.length === 0) return 'error'
  if (!reserveListHeight.value && totalAllItems.value === 0) return 'empty'
  const rows = reserveListHeight.value ? props.job.total_items : visibleItems.value.length
  const hasPager = reserveListHeight.value ? props.job.total_items > ITEMS_PER_PAGE : totalItemPages.value > 1
  return `ready:${Math.min(rows, SCROLL_VIEWPORT_ROWS)}:${hasPager ? 1 : 0}`
})

function statusPillClass(variant: ReturnType<typeof jobStatusMeta>['variant']) {
  if (variant === 'destructive') return 'border-red-500/25 bg-red-500/10 text-red-600 dark:text-red-400'
  if (variant === 'secondary') return 'border-transparent bg-secondary text-secondary-foreground'
  return 'border-border bg-card/90 text-foreground'
}

function warmDeletePopover() {
  if (!deletePopoverMounted.value) {
    deletePopoverMounted.value = true
  }
}

function openDeletePopoverNow() {
  deletePopoverDefaultOpen.value = true
  deletePopoverMounted.value = true
}

const retryButtonText = computed(() => {
  if (isExportJob.value) return '重试导出'
  if (isMetadataJob.value) return '重试补全'
  if (props.job.status === 'cancelled' && Number(props.job.failed_items || 0) === 0) {
    return '继续未完成'
  }
  if (Number(props.job.failed_items || 0) === 0) return '重试任务'
  if (Number(props.job.failed_items || 0) > 0 && props.job.status !== 'cancelled') {
    return '重试失败项'
  }
  return '重试 / 续传'
})

const retryButtonTitle = computed(() => {
  if (isExportJob.value) return '在当前任务中按原筛选条件重新导出链接'
  if (isMetadataJob.value) return '在当前任务中继续补全缺少画质或文件大小的基线视频'
  return '在当前任务卡片上继续执行，保留已完成条目和下载断点'
})

const itemFilterPills = computed(() =>
  itemMeta.value
    ? buildItemStatusPillsFromCounts(itemMeta.value.status_counts, itemMeta.value.total_all, {
        isMetadataJob: isMetadataJob.value,
        activeFilter: itemStatusFilter.value,
      })
    : buildItemStatusPills(items.value, {
        isMetadataJob: isMetadataJob.value,
        activeFilter: itemStatusFilter.value,
      })
)

const filteredItems = computed(() =>
  isPaginated.value ? items.value : filterJobItemsByStatus(items.value, itemStatusFilter.value)
)
const filteredTotal = computed(() =>
  isPaginated.value ? Number(itemMeta.value?.total ?? 0) : filteredItems.value.length
)
const totalItemPages = computed(() => Math.max(1, Math.ceil(filteredTotal.value / ITEMS_PER_PAGE)))
const safeItemPage = computed(() => Math.min(Math.max(1, itemPage.value), totalItemPages.value))
const itemPageStart = computed(() => {
  const displayedPage = isPaginated.value
    ? Math.min(Math.max(1, Number(itemMeta.value?.page || safeItemPage.value)), totalItemPages.value)
    : safeItemPage.value
  return (displayedPage - 1) * ITEMS_PER_PAGE
})
const visibleItems = computed(() =>
  isPaginated.value
    ? items.value
    : filteredItems.value.slice(itemPageStart.value, itemPageStart.value + ITEMS_PER_PAGE)
)
function isCompactDeferredItem(item: JobItemRecord) {
  return (item.status === 'done' || item.status === 'downloaded') && !item.error_message
}
const stagingItems = computed(() => !renderFullPage.value && visibleItems.value.length > INITIAL_RENDER_ITEMS)
const stagedSpacerStyle = computed<Record<string, string> | undefined>(() => {
  if (!stagingItems.value) return undefined
  let compact = 0
  let regular = 0
  for (let i = INITIAL_RENDER_ITEMS; i < visibleItems.value.length; i += 1) {
    if (isCompactDeferredItem(visibleItems.value[i])) compact += 1
    else regular += 1
  }
  return {
    '--staged-compact': String(compact),
    '--staged-regular': String(regular),
  }
})
const renderedItems = computed(() =>
  stagingItems.value ? visibleItems.value.slice(0, INITIAL_RENDER_ITEMS) : visibleItems.value
)
const itemIndexWidthClass = computed(() => {
  const maxIndex = itemPageStart.value + visibleItems.value.length
  if (maxIndex >= 1000) return 'w-7 sm:w-8 text-right'
  if (maxIndex >= 100) return 'w-6 text-right'
  return 'w-[18px] text-left'
})

watch(totalItemPages, (maxPage) => {
  if (itemPage.value > maxPage) {
    itemPage.value = maxPage
  }
})

const transferProgressMap = computed<Partial<Record<number, TransferProgress>>>(() => {
  if (!detailsMounted.value || !tracksLiveProgress.value) return {}
  const map: Partial<Record<number, TransferProgress>> = Object.create(null)
  for (const item of renderedItems.value) {
    if (item.status !== 'downloading' && item.status !== 'remuxing' && item.status !== 'uploading') continue
    const isUploading = item.status === 'uploading'
    const rawLive = store.liveProgress[item.id]
    const rawPhase = String(rawLive?.phase || '').toLowerCase()
    const liveIsUploadPhase = rawPhase === 'uploading' || rawPhase === 'verifying' || rawPhase === 'queued'
    const live = rawLive && (isUploading ? liveIsUploadPhase : !liveIsUploadPhase) ? rawLive : undefined
    const phase = String(live?.phase || (isUploading ? 'uploading' : item.status === 'remuxing' ? 'remuxing' : 'downloading')).toLowerCase()
    const isRemuxing = phase === 'remuxing'
    const done = live
      ? Number(live.bytes_downloaded || 0)
      : (isUploading || isRemuxing ? 0 : Number(item.bytes_downloaded || 0))
    const total = live && Number(live.bytes_total || 0) > 0
      ? Number(live.bytes_total)
      : Number(item.bytes_total || 0)
    const speed = live ? Number(live.speed_bps || 0) : 0
    const pct = phase === 'verifying'
      ? 100
      : total > 0
        ? Math.min(isUploading ? 100 : 99.9, Math.round((done / total) * 1000) / 10)
        : 0
    const hasProgress = phase === 'verifying' || done > 0 || speed > 0
    const isEstimatedTotal =
      !isUploading &&
      phase === 'downloading' &&
      (Boolean(live?.estimated_total) || (item.is_hls ?? String(item.download_url || '').toLowerCase().includes('.m3u8')))
    map[item.id] = {
      phase,
      doneText: formatBytes(done),
      totalText: total > 0 ? `${isEstimatedTotal ? '≈ ' : ''}${formatBytes(total)}` : '',
      isEstimatedTotal,
      speedText: speed > 0 ? formatSpeed(speed) : '',
      pct,
      hasProgress,
    }
  }
  return map
})

const schedulerChip = computed(() => {
  if (!tracksLiveProgress.value) return null
  const st = store.schedulerStatus[props.job.id]
  if (!st || typeof st !== 'object') return null
  // The scheduler keeps reporting disk space while uploads drain. The job
  // badge describes download activity, not the machine's free-space level.
  const active = st.active_downloads ?? liveMetrics.value.downloadingCount
  const waiting = Number(st.waiting_for_space || 0)
  if (active <= 0 && waiting <= 0) return null
  const level = String(st.level || 'green')
  const freeText = st.free_bytes > 0 ? formatBytes(st.free_bytes) : '0 B'
  const limit = st.allowed_downloads ?? st.max_downloads ?? 0
  const dlInfo = limit > 0 ? `下载 ${active}/${limit}` : `下载 ${active} 个`
  if (waiting > 0 || level === 'red') {
    return {
      text: waiting > 0 ? `等待上传释放空间 · 余量 ${freeText}` : `磁盘余量低 ${freeText} · ${dlInfo}`,
      toneClass: 'border-red-500/30 bg-red-500/10 text-red-700 dark:text-red-300',
      dotClass: 'bg-red-500',
    }
  }
  if (level === 'orange') {
    return {
      text: `磁盘紧张 ${freeText} · ${dlInfo}`,
      toneClass: 'border-orange-500/30 bg-orange-500/10 text-orange-700 dark:text-orange-300',
      dotClass: 'bg-orange-500',
    }
  }
  if (level === 'yellow' && (st.max_downloads == null || limit < st.max_downloads)) {
    return {
      text: `磁盘收紧 ${freeText} · ${dlInfo}`,
      toneClass: 'border-amber-500/30 bg-amber-500/10 text-amber-700 dark:text-amber-300',
      dotClass: 'bg-amber-500',
    }
  }
  return {
    text: `余量 ${freeText} · ${dlInfo}`,
    toneClass: 'border-border/80 bg-card/80 text-muted-foreground',
    dotClass: 'bg-emerald-500',
  }
})

function cancelItemSwitch() {
  itemsLoadSeq++
  loadingItems.value = false
  itemsLoadError.value = ''
  clearSwitchLoadingTimer()
}

function selectItemFilter(val: string) {
  if (itemStatusFilter.value === val) return
  cancelItemSwitch()
  itemStatusFilter.value = val
  itemPage.value = 1
  if (itemListScrollRef.value) itemListScrollRef.value.scrollTop = 0
  if (!expanded.value || (!isPaginated.value && !shouldPaginate.value)) return
  const query = currentItemQuery()
  if (!query) return
  const cached = store.activateJobDetailSlice(props.job.id, query)
  if (cached.hit) {
    itemsLoadError.value = ''
    if (!cached.fresh) {
      void store.loadJobDetail(props.job.id, query).catch(() => {})
    }
    return
  }
  void ensureItemsLoaded(true)
}

function goItemPage(nextPage: number) {
  const clamped = Math.min(Math.max(1, nextPage), totalItemPages.value)
  if (clamped === itemPage.value) return
  cancelItemSwitch()
  itemPage.value = clamped
  if (itemListScrollRef.value) itemListScrollRef.value.scrollTop = 0
  if (!expanded.value || !isPaginated.value) return
  const query = currentItemQuery()
  if (!query) return
  const cached = store.activateJobDetailSlice(props.job.id, query)
  if (cached.hit) {
    itemsLoadError.value = ''
    if (!cached.fresh) {
      void store.loadJobDetail(props.job.id, query).catch(() => {})
    }
    return
  }
  void ensureItemsLoaded(true)
}

function prefetchFilterPill(val: string) {
  if (!props.routeActive || !expanded.value || !isPaginated.value || val === itemStatusFilter.value || !store.authenticated) return
  void store.prefetchJobDetailSlice(props.job.id, {
    page: 1,
    page_size: ITEMS_PER_PAGE,
    status: val,
  })
}

function prefetchItemPage(targetPage: number) {
  if (!props.routeActive || !expanded.value || !isPaginated.value || !store.authenticated) return
  const clamped = Math.min(Math.max(1, targetPage), totalItemPages.value)
  if (clamped === itemPage.value) return
  void store.prefetchJobDetailSlice(props.job.id, {
    page: clamped,
    page_size: ITEMS_PER_PAGE,
    status: itemStatusFilter.value,
  })
}

function warmHotFilterSlices() {
  if (!props.routeActive || !expanded.value || !isPaginated.value || !store.authenticated || warmedHotFilters || cancelHotFilterIdle) return
  const warm = () => {
    cancelHotFilterIdle = undefined
    if (!props.routeActive || !expanded.value || !store.authenticated) return
    const counts = itemMeta.value?.status_counts
    const priority = ['failed', 'uploading', 'remuxing', 'downloading', 'downloaded', 'pending', 'done', 'skipped', 'cancelled']
    const hot = priority.filter((status) => status !== itemStatusFilter.value && Number(counts?.[status] || 0) > 0).slice(0, 2)
    warmedHotFilters = hot.length > 0
    for (const status of hot) prefetchFilterPill(status)
  }
  if (typeof window !== 'undefined' && typeof window.requestIdleCallback === 'function') {
    const id = window.requestIdleCallback(warm)
    cancelHotFilterIdle = () => window.cancelIdleCallback(id)
  } else {
    const timer = setTimeout(warm, 120)
    cancelHotFilterIdle = () => clearTimeout(timer)
  }
}

const exportFilename = computed(() => buildExportFilename(props.job))

function effectiveItemStatus(item: JobItemRecord): JobItemStatus {
  if (!isCancelling.value && item.status === 'downloading' && transferProgressMap.value[item.id]?.phase === 'remuxing') {
    return 'remuxing'
  }
  return item.status
}

function itemStatusLabel(item: JobItemRecord) {
  const status = effectiveItemStatus(item)
  if (isMetadataJob.value) {
    const labels: Partial<Record<JobItemStatus, string>> = {
      pending: '等待补全',
      done: '已补全',
      failed: '失败',
      cancelled: '已取消',
    }
    return labels[status] || itemStatusMeta(status).label
  }
  return itemStatusMeta(status).label
}

function visibleItemError(item: JobItemRecord) {
  const msg = String(item?.error_message || '').trim()
  if (!msg) return ''
  if (item?.status === 'cancelled' && msg === '已取消') return ''
  return msg
}

let itemsLoadSeq = 0
let prefetchTimer: ReturnType<typeof setTimeout> | null = null
let hoverPrefetch: AbortController | undefined
let cancelHotFilterIdle: (() => void) | undefined
let warmedHotFilters = false
let switchLoadingTimer: ReturnType<typeof setTimeout> | null = null

function clearSwitchLoadingTimer() {
  if (switchLoadingTimer !== null) {
    clearTimeout(switchLoadingTimer)
    switchLoadingTimer = null
  }
  showSwitchLoading.value = false
}

function currentItemQuery() {
  if (!shouldPaginate.value) return undefined
  return {
    page: itemPage.value,
    page_size: ITEMS_PER_PAGE,
    status: itemStatusFilter.value,
  }
}

function hasMatchingItemsCache() {
  const cached = store.jobItems[props.job.id]
  if (!Array.isArray(cached)) return false
  const expectedTotal = Number(props.job.total_items || 0)
  const meta = itemMeta.value
  if (shouldPaginate.value) {
    if (!meta?.paginated) return expectedTotal <= 0 || cached.length >= expectedTotal
    const sameQuery =
      meta.status === itemStatusFilter.value &&
      meta.page === itemPage.value &&
      meta.page_size === ITEMS_PER_PAGE
    if (!sameQuery) return false
    return expectedTotal <= 0 || meta.total_all >= expectedTotal || (!isActive.value && itemsLoaded.value)
  }
  if (meta?.paginated) return false
  return expectedTotal <= 0 || cached.length >= expectedTotal || (!isActive.value && itemsLoaded.value)
}

function cancelPrefetchItems() {
  if (prefetchTimer !== null) {
    clearTimeout(prefetchTimer)
    prefetchTimer = null
  }
}

function schedulePrefetchItems() {
  if (!props.routeActive || detailsMounted.value || hasNoJobItems.value || loadingItems.value || hoverPrefetch || !store.authenticated || hasMatchingItemsCache()) {
    return
  }
  cancelPrefetchItems()
  prefetchTimer = setTimeout(() => {
    prefetchTimer = null
    if (!props.routeActive || detailsMounted.value || hasNoJobItems.value || !store.authenticated || hasMatchingItemsCache()) return
    const controller = new AbortController()
    hoverPrefetch = controller
    void store.prefetchJobDetail(props.job.id, currentItemQuery(), controller.signal).finally(() => {
      if (hoverPrefetch === controller) hoverPrefetch = undefined
    })
  }, 80)
}

function stopFullPageRenderSchedule() {
  cancelFullPageRender?.()
  cancelFullPageRender = null
}

function stopSpeculativePrefetches() {
  cancelPrefetchItems()
  stopFullPageRenderSchedule()
  cancelHotFilterIdle?.()
  cancelHotFilterIdle = undefined
  warmedHotFilters = false
  hoverPrefetch?.abort()
  hoverPrefetch = undefined
  store.cancelJobDetailSlicePrefetches(props.job.id)
}

onViewDeactivated(stopSpeculativePrefetches)
onBeforeUnmount(() => {
  stopSpeculativePrefetches()
  clearSwitchLoadingTimer()
})

async function ensureItemsLoaded(force = false) {
  if (hasNoJobItems.value) return
  if (!force && loadingItems.value) return
  if (!force && hasMatchingItemsCache()) {
    store.touchJobDetail(props.job.id)
    warmHotFilterSlices()
    return
  }
  if (!force && shouldPaginate.value) {
    const query = currentItemQuery()
    if (query) {
      const cached = store.activateJobDetailSlice(props.job.id, query)
      if (cached.hit) {
        itemsLoadError.value = ''
        if (cached.fresh) {
          warmHotFilterSlices()
          return
        }
      }
    }
  }
  const seq = ++itemsLoadSeq
  const isSwitch = totalAllItems.value > 0
  loadingItems.value = true
  itemsLoadError.value = ''
  clearSwitchLoadingTimer()
  if (isSwitch) {
    switchLoadingTimer = setTimeout(() => {
      switchLoadingTimer = null
      if (loadingItems.value && seq === itemsLoadSeq) {
        showSwitchLoading.value = true
      }
    }, 180)
  }
  const query = currentItemQuery()
  const page = itemPage.value
  const filter = itemStatusFilter.value
  const stillCurrent = () => seq === itemsLoadSeq && page === itemPage.value && filter === itemStatusFilter.value
  try {
    const detail = await store.loadJobDetail(props.job.id, query)
    if (!stillCurrent() || (detail?.paginated && (detail.status || 'all') !== filter)) return
    if (detail?.paginated && typeof detail.page === 'number' && detail.page !== itemPage.value) {
      if (itemMeta.value?.page !== detail.page || itemMeta.value.status !== filter) return
      itemPage.value = detail.page
    }
    itemsLoaded.value = !['queued', 'scanning', 'running'].includes(detail?.job?.status || props.job.status)
    if (detail?.paginated) {
      warmHotFilterSlices()
    }
  } catch (err: unknown) {
    if (!stillCurrent()) return
    itemsLoadError.value = getErrorMessage(err, '读取视频明细失败，请重试。')
  } finally {
    if (seq === itemsLoadSeq) {
      loadingItems.value = false
      clearSwitchLoadingTimer()
    }
  }
}

async function toggleExpand() {
  cancelPrefetchItems()
  expanded.value = !expanded.value
  emit('activate', props.job.id, expanded.value)
  if (expanded.value) {
    detailsMounted.value = true
    await ensureItemsLoaded()
  } else {
    detailsSettled.value = false
    ++itemsLoadSeq
    loadingItems.value = false
    clearSwitchLoadingTimer()
    stopSpeculativePrefetches()
  }
}

function ensureFullPageRendered() {
  if (!expanded.value || !props.routeActive) return
  stopFullPageRenderSchedule()
  if (!renderFullPage.value) {
    renderFullPage.value = true
  }
}

function handleDetailsSettled() {
  if (expanded.value) detailsSettled.value = true
}

function handleDetailsAfterLeave() {
  if (expanded.value) return
  // Trimming earlier changes the scrollbar thumb while the list is still visible.
  detailsMounted.value = false
  renderFullPage.value = false
  itemPage.value = 1
}

// A click also updates defaultExpanded via the parent. Only the actual transition
// and the available rows determine when the rest of the page can render.
watch(
  () => detailsSettled.value && expanded.value && props.routeActive && stagingItems.value,
  (ready) => {
    stopFullPageRenderSchedule()
    if (!ready) return
    cancelFullPageRender = scheduleAfterPaint(() => {
      cancelFullPageRender = null
      renderFullPage.value = true
    })
  },
  { immediate: true }
)

watch(() => props.defaultExpanded, async (open) => {
  if (!open || expanded.value) return
  expanded.value = true
  detailsMounted.value = true
  await ensureItemsLoaded()
})

watch(
  [() => props.job.total_items, () => props.job.status],
  async ([total]) => {
    if (props.routeActive && expanded.value && Number(total || 0) > totalAllItems.value) {
      await ensureItemsLoaded(true)
    }
  }
)

watch(
  // Releasing a pin can evict the rows immediately, even mid-collapse.
  () => props.routeActive && detailsMounted.value ? props.job.id : null,
  (id, _, onCleanup) => {
    if (id === null || hasNoJobItems.value) return
    onCleanup(store.pinJobDetail(id))
    if (!expanded.value) return
    // Expanding can reuse the request from hovering over the collapsed card.
    hoverPrefetch = undefined
    ensureItemsLoaded()
  },
  { immediate: true, flush: 'sync' }
)

watch(() => props.routeActive, (active) => {
  if (!active) stopSpeculativePrefetches()
}, { flush: 'sync' })

async function handleCancel() {
  if (busyAction.value || isCancelling.value) return
  const jobId = props.job.id
  busyAction.value = true
  store.markJobCancelling(jobId)
  try {
    await api.cancelJob(jobId)
  } catch (err: unknown) {
    store.clearJobCancelling(jobId)
    store.notify(getErrorMessage(err), 'error')
  } finally {
    busyAction.value = false
  }
}

async function handleRetry() {
  busyAction.value = true
  try {
    const jobId = props.job.id
    const res = await api.retryFailedJob(jobId)
    store.notify(res.job.id === jobId
      ? `任务 #${res.job.id} 已加入队列，正在原任务上继续续传`
      : `已创建重试任务 #${res.job.id}`, 'success')
    store._upsertJob(res.job)
    const reloadItems = expanded.value || Array.isArray(store.jobItems[jobId])
    await Promise.all([
      reloadItems ? store.loadJobDetail(jobId, currentItemQuery()).catch(() => {}) : null,
      store.refreshJobs(),
    ])
  } catch (err: unknown) {
    store.notify(getErrorMessage(err), 'error')
  } finally {
    busyAction.value = false
  }
}

async function handleDelete() {
  busyAction.value = true
  try {
    await api.deleteJob(props.job.id)
    store.removeJobs([props.job.id])
    store.notify(`已删除任务 #${props.job.id}`, 'info')
    emit('deleted', props.job.id)
  } catch (err: unknown) {
    store.notify(getErrorMessage(err), 'error')
  } finally {
    busyAction.value = false
  }
}

async function downloadExportTxt() {
  if (busyAction.value || !hasExportText.value) return
  busyAction.value = true
  try {
    const job = props.job.export_text ? props.job : (await api.getJob(props.job.id, { page: 1, page_size: 1, include_export: true })).job
    const text = job.export_text
    if (!text) {
      store.notify('没有可导出的页面链接。', 'info')
      return
    }
    const url = URL.createObjectURL(new Blob([text], { type: 'text/plain;charset=utf-8' }))
    try {
      const a = document.createElement('a')
      a.href = url
      a.download = buildExportFilename(job)
      a.click()
    } finally {
      URL.revokeObjectURL(url)
    }
  } catch (err: unknown) {
    store.notify(getErrorMessage(err, '导出 TXT 失败'), 'error')
  } finally {
    busyAction.value = false
  }
}
</script>

<template>
  <Card
    :class="[
      'job-card overflow-hidden transition-[border-color,background-color] duration-150',
      selected
        ? 'border-brand/45 bg-brand/[0.03] dark:bg-brand/[0.06]'
        : focused
          ? 'border-brand/50 ring-2 ring-brand/10'
          : isActive
            ? 'border-brand/35 shadow-xs'
            : 'hover:border-foreground/20',
    ]"
  >
    <!-- Job Header -->
    <div
      class="px-3 sm:px-5 py-3 sm:py-4 cursor-pointer select-none"
      @pointerenter="schedulePrefetchItems"
      @pointerleave="cancelPrefetchItems"
      @click="toggleExpand"
    >
      <div class="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-2.5 sm:gap-3.5">
        <!-- Left: Checkbox + Avatar/Icon + Title & Capsules -->
        <div class="min-w-0 w-full sm:w-auto sm:flex-1 flex items-start sm:items-center gap-2 sm:gap-3.5">
          <div v-if="selectable" class="shrink-0 pt-2 sm:pt-0" @click.stop>
            <Checkbox
              :model-value="selected"
              :disabled="isActive"
              :title="isActive ? '运行或排队中的任务请先停止后再删除' : '勾选此任务'"
              @update:model-value="emit('toggle-select', job.id)"
            />
          </div>

          <!-- Visual Anchor: Creator Avatar / Stack / Category Tile -->
          <div class="relative w-9 h-9 sm:w-10 sm:h-10 shrink-0">
            <!-- Single Creator / Liked -->
            <template v-if="visual.avatars.length === 1">
              <div
                v-if="visual.avatars[0].isLiked"
                class="w-9 h-9 sm:w-10 sm:h-10 rounded-full bg-gradient-to-br from-rose-500 to-pink-600 text-white flex items-center justify-center shadow-xs"
              >
                <Heart class="w-4 h-4 fill-white/95" />
              </div>
              <div
                v-else-if="visual.avatars[0].isFavorites"
                class="w-9 h-9 sm:w-10 sm:h-10 rounded-full bg-gradient-to-br from-red-500 to-rose-600 text-white flex items-center justify-center shadow-xs"
              >
                <Bookmark class="w-4 h-4 fill-white/95" />
              </div>
              <SoftAvatar
                v-else
                :src="visual.avatars[0].avatarUrl"
                :fallback-src="visual.avatars[0].fallbackAvatarUrl"
                :width="40"
                :height="40"
                container-class="w-9 h-9 sm:w-10 sm:h-10 rounded-full ring-1 ring-border/70 shadow-2xs"
                :fallback-class="`bg-gradient-to-br text-white text-xs font-semibold shadow-xs ${avatarGradient(visual.avatars[0].name)}`"
              >
                <template #fallback>
                  <span>{{ visual.avatars[0].name.slice(0, 1).toUpperCase() }}</span>
                </template>
              </SoftAvatar>
              <span
                class="absolute -bottom-0.5 -right-0.5 w-[18px] h-[18px] rounded-full bg-card ring-1 ring-border flex items-center justify-center shadow-2xs"
                :title="visual.category.label"
              >
                <component :is="categoryIcon" class="w-2.5 h-2.5 text-foreground/80" />
              </span>
            </template>

            <!-- Multi-Creator Avatar Cluster -->
            <template v-else-if="visual.avatars.length > 1">
              <div
                aria-hidden="true"
                :class="[
                  'job-avatar-cluster relative',
                  visual.avatars.length === 2 ? 'job-avatar-cluster--pair' : 'job-avatar-cluster--trio',
                ]"
              >
                <span
                  v-for="(av, idx) in visual.avatars.slice(0, 3)"
                  :key="av.key"
                  :class="['job-avatar-cluster-item', `job-avatar-cluster-item--${idx}`]"
                >
                  <span
                    v-if="av.isLiked"
                    class="w-full h-full rounded-full bg-gradient-to-br from-rose-500 to-pink-600 text-white flex items-center justify-center"
                  >
                    <Heart class="w-2.5 h-2.5 fill-white/95" />
                  </span>
                  <span
                    v-else-if="av.isFavorites"
                    class="w-full h-full rounded-full bg-gradient-to-br from-red-500 to-rose-600 text-white flex items-center justify-center"
                  >
                    <Bookmark class="w-2.5 h-2.5 fill-white/95" />
                  </span>
                  <SoftAvatar
                    v-else
                    :src="av.avatarUrl"
                    :fallback-src="av.fallbackAvatarUrl"
                    :width="26"
                    :height="26"
                    container-class="w-full h-full rounded-full"
                    :fallback-class="`bg-gradient-to-br text-white text-[10px] font-semibold ${avatarGradient(av.name)}`"
                  >
                    <template #fallback>
                      <span>{{ av.name.slice(0, 1).toUpperCase() }}</span>
                    </template>
                  </SoftAvatar>
                </span>
              </div>
            </template>

            <!-- Category Icon Tile (URL Batch / Metadata / System) -->
            <div
              v-else
              :class="['w-9 h-9 sm:w-10 sm:h-10 rounded-xl flex items-center justify-center', visual.category.iconClass]"
            >
              <component :is="categoryIcon" class="w-4 h-4" />
            </div>
          </div>

          <!-- Structured Title + Capsules + Metrics -->
          <div class="min-w-0 flex-1 space-y-1.5">
            <!-- Row 1: Category Pill + Title + Parameter Capsules -->
            <div class="flex flex-wrap items-center gap-1.5 min-w-0">
              <span
                :class="[
                  'inline-flex h-[22px] items-center gap-1 rounded-full border px-2 sm:px-2.5 text-[11px] font-medium leading-none shrink-0 whitespace-nowrap',
                  visual.category.pillClass,
                ]"
              >
                <component :is="categoryIcon" class="w-3 h-3 shrink-0" />
                <span>{{ visual.category.label }}</span>
              </span>
              <SiteBadge v-if="visual.site" :site="visual.site" size="xs" />

              <span
                class="text-sm sm:text-[15px] font-semibold tracking-tight text-foreground truncate max-w-full sm:max-w-[340px]"
                :title="job.label || visual.title"
              >
                {{ visual.title }}
              </span>

              <span
                v-for="(cap, cIdx) in visual.capsules"
                :key="cIdx"
                :class="[
                  'inline-flex h-[22px] items-center rounded-full border px-2 sm:px-2.5 text-[11px] leading-none shrink-0 whitespace-nowrap',
                  cap.handle ? 'font-normal tracking-normal' : cap.mono ? 'font-mono tabular-nums' : 'font-medium',
                  capsuleClass(cap),
                ]"
              >
                <template v-if="cap.handle && cap.text.startsWith('@')">
                  <span class="opacity-65 mr-[1px]">@</span>
                  <span>{{ cap.text.slice(1) }}</span>
                </template>
                <template v-else>{{ cap.text }}</template>
              </span>

              <span class="inline-flex h-[22px] items-center rounded-full bg-secondary/80 px-2 text-[11px] leading-none font-mono text-muted-foreground tabular-nums shrink-0 whitespace-nowrap">
                #{{ job.id }}
              </span>
            </div>

            <!-- Row 2: Compact Metric Chips + Timestamp -->
            <div class="flex flex-wrap items-center gap-1.5 text-[11px] text-muted-foreground tabular-nums">
              <span class="inline-flex items-center gap-1 rounded-md border border-border/70 bg-surface-subtle px-2 py-0.5 whitespace-nowrap">
                <span>进度</span>
                <strong class="font-semibold text-foreground">{{ liveMetrics.done }}</strong>
                <span class="text-muted-foreground/60">/</span>
                <span>{{ liveMetrics.total }}</span>
              </span>

              <span
                v-if="liveMetrics.uploaded > 0"
                class="inline-flex items-center gap-1 rounded-md border border-emerald-500/20 bg-emerald-500/8 px-2 py-0.5 text-emerald-700 dark:text-emerald-300 font-medium whitespace-nowrap"
              >
                <CloudUpload class="w-3 h-3 shrink-0" />
                已上传 {{ liveMetrics.uploaded }}
              </span>

              <span
                v-if="liveMetrics.skipped > 0"
                class="inline-flex items-center rounded-md border border-border/70 bg-surface-subtle px-2 py-0.5 whitespace-nowrap"
              >
                跳过 {{ liveMetrics.skipped }}
              </span>

              <span
                v-if="liveMetrics.failed > 0"
                class="inline-flex items-center rounded-md border border-red-500/25 bg-red-500/8 px-2 py-0.5 text-red-600 dark:text-red-400 font-medium whitespace-nowrap"
              >
                失败 {{ liveMetrics.failed }}
              </span>

              <span class="inline-flex items-center gap-1 text-muted-foreground/85 pl-0.5 whitespace-nowrap">
                <Clock class="w-3 h-3 opacity-70 shrink-0" />
                <span>{{ formatDateTime(job.created_at) }}</span>
                <span v-if="liveMetrics.durationText" class="text-muted-foreground/70">
                  · {{ liveMetrics.durationText }}
                </span>
              </span>
            </div>
          </div>
        </div>

        <!-- Right: Status Pill + Action Buttons -->
        <div
          class="flex flex-wrap items-center justify-between sm:justify-end gap-1.5 shrink-0 w-full sm:w-auto sm:ml-auto pt-2 sm:pt-0 border-t sm:border-t-0 border-border/60"
          @click.stop
        >
          <span
            :class="[
              'inline-flex items-center gap-1.5 rounded-full border font-medium whitespace-nowrap h-6 px-2.5 text-[11px]',
              statusPillClass(statusMeta.variant),
            ]"
          >
            <span
              v-if="statusMeta.dot"
              :class="[
                'w-1.5 h-1.5 rounded-full shrink-0',
                routeActive ? statusMeta.dot : statusMeta.dot.replace(' animate-pulse', ''),
              ]"
            />
            <span class="btn-text-trim">{{ statusMeta.label }}</span>
          </span>

          <div class="flex items-center gap-1.5">
            <Button
              v-if="hasExportText"
              variant="outline"
              size="xs"
              class="h-8 sm:h-7"
              :title="`导出为 ${exportFilename}`"
              :disabled="busyAction"
              @click="downloadExportTxt"
            >
              <DownloadIcon class="w-3.5 h-3.5" />
              导出 TXT
            </Button>

            <Button
              v-if="isActive"
              variant="outline"
              size="xs"
              class="h-8 sm:h-7 text-red-600 dark:text-red-400 hover:text-red-600 hover:bg-red-500/10 border-red-500/30"
              :disabled="busyAction || isCancelling"
              @click="handleCancel"
            >
              <Loader2 v-if="isCancelling" class="w-3 h-3 animate-spin" />
              <Square v-else class="w-3 h-3" />
              {{ isCancelling ? '停止中...' : '停止' }}
            </Button>

            <Button
              v-if="canRetry"
              variant="outline"
              size="xs"
              class="h-8 sm:h-7"
              :disabled="busyAction"
              :title="retryButtonTitle"
              @click="handleRetry"
            >
              <RotateCcw :class="['w-3.5 h-3.5', busyAction ? 'animate-spin' : '']" />
              {{ retryButtonText }}
            </Button>

            <template v-if="!isActive">
              <ConfirmPopover
                v-if="deletePopoverMounted"
                :title="`删除任务记录 #${job.id}？`"
                description="仅删除队列记录，不会删除已下载的视频与历史去重记录。"
                confirm-text="删除"
                :default-open="deletePopoverDefaultOpen"
                @confirm="handleDelete"
                @open-change="(v) => { if (!v) deletePopoverDefaultOpen = false }"
              >
                <button
                  type="button"
                  class="inline-flex items-center justify-center h-8 w-8 sm:h-7 sm:w-7 rounded-lg text-muted-foreground hover:bg-accent hover:text-red-600 transition-colors cursor-pointer disabled:pointer-events-none disabled:opacity-50"
                  title="删除任务记录"
                  :disabled="busyAction"
                >
                  <Trash2 class="w-3.5 h-3.5" />
                </button>
              </ConfirmPopover>
              <button
                v-else
                type="button"
                class="inline-flex items-center justify-center h-8 w-8 sm:h-7 sm:w-7 rounded-lg text-muted-foreground hover:bg-accent hover:text-red-600 transition-colors cursor-pointer disabled:pointer-events-none disabled:opacity-50"
                title="删除任务记录"
                :disabled="busyAction"
                @pointerenter="warmDeletePopover"
                @focus="warmDeletePopover"
                @click="openDeletePopoverNow"
              >
                <Trash2 class="w-3.5 h-3.5" />
              </button>
            </template>

            <button
              type="button"
              class="inline-flex items-center justify-center h-8 w-8 sm:h-7 sm:w-7 rounded-lg text-muted-foreground hover:bg-accent hover:text-foreground transition-colors cursor-pointer"
              :aria-label="expanded ? '收起任务明细' : '展开任务明细'"
              :aria-expanded="expanded"
              :aria-controls="`job-details-${job.id}`"
              :aria-busy="loadingItems"
              @click="toggleExpand"
            >
              <ChevronDown :class="['w-4 h-4 transition-transform duration-[280ms] ease-[cubic-bezier(0.28,0.12,0.2,1)]', expanded ? 'rotate-180' : '']" />
            </button>
          </div>
        </div>
      </div>

      <!-- Live Telemetry & Progress Bar Strip -->
      <div
        v-if="isActive"
        class="mt-3 sm:mt-3.5 rounded-xl border border-border/75 bg-surface-subtle/80 dark:bg-surface-subtle/45 px-3 sm:px-3.5 py-2 sm:py-2.5 space-y-1.5"
      >
        <div class="flex flex-wrap items-center justify-between gap-2 text-[11px] tabular-nums">
          <span class="inline-flex items-center gap-1.5 text-muted-foreground" aria-live="polite">
            <Spinner :paused="!routeActive" :class="['w-3 h-3 shrink-0', isCancelling ? 'text-amber-500' : 'text-brand']" />
            <span>{{ isCancelling ? '正在安全停止任务并保留断点与本地文件...' : liveMetrics.phaseText }}</span>
          </span>
          <div v-if="!isCancelling" class="flex flex-wrap items-center gap-1.5 sm:ml-auto">
            <span
              v-if="schedulerChip"
              :class="[
                'inline-flex items-center gap-1 rounded-full border px-2 py-0.5 font-mono text-[10px] font-medium max-w-full',
                schedulerChip.toneClass,
              ]"
            >
              <span :class="['w-1.5 h-1.5 rounded-full shrink-0', schedulerChip.dotClass]" />
              <span class="truncate">{{ schedulerChip.text }}</span>
            </span>
            <span
              v-if="liveMetrics.downloadSpeedBps > 0"
              class="inline-flex items-center rounded-full border border-emerald-500/25 bg-emerald-500/10 px-2 py-0.5 font-mono text-[10px] font-semibold text-emerald-700 dark:text-emerald-300"
              title="实时总下载速率"
            >
              ↓ {{ formatSpeed(liveMetrics.downloadSpeedBps) }}
            </span>
            <span
              v-if="liveMetrics.uploadSpeedBps > 0"
              class="inline-flex items-center rounded-full border border-amber-500/25 bg-amber-500/10 px-2 py-0.5 font-mono text-[10px] font-semibold text-amber-700 dark:text-amber-300"
              title="实时总上传速率"
            >
              ↑ {{ formatSpeed(liveMetrics.uploadSpeedBps) }}
            </span>
            <span
              v-if="!liveMetrics.indeterminate && (liveMetrics.total > 0 || liveMetrics.hasScanProgress)"
              class="font-mono font-semibold text-foreground"
            >
              {{ liveMetrics.percent }}%
            </span>
          </div>
        </div>
        <div class="relative h-1.5 w-full overflow-hidden rounded-full bg-secondary">
          <div
            v-if="isCancelling || liveMetrics.indeterminate"
            :class="['h-full w-full', routeActive && 'animate-pulse', isCancelling ? 'bg-amber-500/55' : 'bg-primary/80']"
          />
          <div
            v-else
            class="h-full w-full bg-primary transition-transform duration-200 ease-out"
            :style="{ transform: `translateX(-${100 - Math.max(0, Math.min(100, liveMetrics.percent || 0))}%)` }"
          />
        </div>
      </div>

      <div
        v-if="job.error_message"
        class="mt-2.5 rounded-lg border border-red-500/20 bg-red-500/8 px-3 py-1.5 text-xs text-red-600 dark:text-red-400"
      >
        {{ job.error_message }}
      </div>
    </div>

    <!-- Expanded Per-Video Rows -->
    <AnimatedCollapse
      :id="`job-details-${job.id}`"
      :open="detailsOpen"
      :paused="detailsOpen && !routeActive"
      :content-key="detailsContentKey"
      @after-enter="handleDetailsSettled"
      @after-resize="handleDetailsSettled"
      @after-leave="handleDetailsAfterLeave"
    >
      <div
        v-if="detailsMounted"
        class="job-details border-t border-border bg-surface-subtle/50 dark:bg-surface-subtle/25 px-2.5 sm:px-5 py-2.5 sm:py-3.5"
        @click="!focused && emit('activate', job.id, true)"
      >
        <div v-if="loadingFirstPage" class="space-y-2.5">
          <div class="flex items-center justify-center gap-2 text-xs text-muted-foreground leading-none" :class="reserveListHeight ? 'h-7 sm:h-6' : 'py-5'">
            <Loader2 class="w-3.5 h-3.5 animate-spin shrink-0 text-brand" />
            <span>加载视频明细...</span>
          </div>
          <div v-if="reserveListHeight" class="h-96" aria-hidden="true" />
          <div v-if="reserveListHeight && job.total_items > ITEMS_PER_PAGE" class="h-9 sm:h-8" aria-hidden="true" />
        </div>

        <div v-else-if="itemsLoadError && totalAllItems === 0 && items.length === 0" class="py-4 flex flex-wrap items-center justify-center gap-2 text-xs text-muted-foreground">
          <span>{{ itemsLoadError }}</span>
          <Button variant="outline" size="xs" @click="ensureItemsLoaded(true)">重试加载</Button>
        </div>

        <div v-else-if="totalAllItems === 0" class="py-4 text-center text-xs text-muted-foreground">
          <template v-if="!isActive && job.status !== 'completed' && (job.kind === 'baseline_sync' || job.kind === 'check_updates')">
            {{ job.kind === 'baseline_sync' ? '基线同步' : '检查更新' }}{{ statusMeta.label }}。
            <span v-if="job.done_items > 0">
              {{ job.kind === 'baseline_sync' ? '已登记' : '已发现' }} {{ job.done_items }} 个视频，结果可能不完整。
            </span>
            <span v-else>未获得完整的扫描结果。</span>
            <span v-if="canRetry">可在此任务中重试。</span>
          </template>
          <template v-else-if="isExportJob">
            {{ hasExportText ? '页面链接导出任务（点击右上角“导出 TXT”下载）' : isActive ? '正在筛选并整理页面链接...' : '没有可导出的符合条件的视频页面链接。' }}
          </template>
          <template v-else-if="job.kind === 'check_updates'">
            {{
              isActive
                ? '正在扫描目标列表检查更新（仅检查，不下载）...'
                : Number(job.done_items || job.total_items || 0) > 0
                  ? `仅检查更新模式：发现 ${job.done_items || job.total_items} 个新视频，不会自动下载或上传（如需下载请在「自动追更」点击「立即全量追更」，或在「实时日志」查看明细）`
                  : '仅检查更新模式：本次未发现新视频'
            }}
          </template>
          <template v-else-if="job.kind === 'baseline_sync'">
            {{
              isActive
                ? '正在扫描并登记基线视频（仅去重，不下载）...'
                : Number(job.done_items || job.total_items || 0) > 0
                  ? `基线初始化完成：已登记 ${job.done_items || job.total_items} 个已有视频用于去重（不下载文件，可在「历史记录」筛选查看）`
                  : '基线初始化完成：未发现可登记的视频'
            }}
          </template>
          <template v-else>
            暂无视频条目（可能仍在扫描列表或无新视频）
          </template>
        </div>

        <div v-else class="space-y-2.5">
          <div v-if="itemFilterPills.length > 1" class="flex flex-wrap items-center justify-between gap-2">
            <div class="flex items-center gap-1.5 flex-nowrap overflow-x-auto no-scrollbar mobile-scroll-fade-r pr-5 max-sm:py-0.5 max-sm:-my-0.5 sm:pr-0 sm:overflow-visible max-w-full sm:flex-wrap">
              <Button
                v-for="pill in itemFilterPills"
                :key="pill.value"
                variant="outline"
                size="xs"
                :aria-pressed="itemStatusFilter === pill.value"
                :class="[
                  'h-7 sm:h-6 px-2.5 rounded-full text-[11px] font-medium gap-1.5 shrink-0 shadow-none hover:shadow-none tabular-nums',
                  itemStatusFilter === pill.value
                    ? 'border-brand/35 bg-brand/10 dark:bg-brand/15 text-brand hover:bg-brand/10 hover:border-brand/35 dark:hover:bg-brand/15'
                    : 'border-border bg-card text-muted-foreground hover:text-foreground hover:border-foreground/20',
                ]"
                @pointerenter="prefetchFilterPill(pill.value)"
                @click="selectItemFilter(pill.value)"
              >
                <span v-if="pill.dot" :class="['w-1.5 h-1.5 rounded-full shrink-0', pill.dot]" />
                <span>{{ pill.label }}</span>
                <span class="font-mono text-[10px] opacity-80">{{ pill.count }}</span>
              </Button>
            </div>
            <span v-if="filteredTotal > ITEMS_PER_PAGE || showSwitchLoading" class="inline-flex items-center gap-1.5 text-[11px] text-muted-foreground tabular-nums">
              <Loader2 v-if="showSwitchLoading" class="w-3 h-3 animate-spin shrink-0 text-brand" />
              <template v-if="filteredTotal > ITEMS_PER_PAGE">
                第 {{ itemPageStart + 1 }}–{{ itemPageStart + visibleItems.length }} / 共 {{ filteredTotal }} 项
              </template>
            </span>
          </div>

          <div v-if="itemsLoadError" class="py-2 flex flex-wrap items-center justify-center gap-2 text-xs text-muted-foreground">
            <span>{{ itemsLoadError }}</span>
            <Button variant="outline" size="xs" @click="ensureItemsLoaded(true)">重试加载</Button>
          </div>

          <div v-if="visibleItems.length === 0 && !loadingItems" class="py-4 text-center text-xs text-muted-foreground">
            当前筛选下没有条目
          </div>

          <div
            v-else-if="visibleItems.length > 0"
            ref="itemListScrollRef"
            :class="[
              'job-items-scroll space-y-1.5 max-h-96 overflow-y-auto pr-0.5 sm:pr-1 transition-opacity duration-150',
              showSwitchLoading && 'opacity-65',
            ]"
            @scroll.passive="ensureFullPageRendered"
          >
            <div
              v-for="(item, idx) in renderedItems"
              :key="item.id"
              :class="[
                'job-item-row rounded-lg border border-border/80 bg-card px-2.5 sm:px-3.5 py-2 sm:py-2.5 space-y-1.5 sm:space-y-2 transition-colors hover:border-foreground/20',
                idx >= 8 && 'cv-deferred-job-item',
                idx >= 8 && isCompactDeferredItem(item) && 'job-item-compact',
              ]"
            >
              <div class="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-1.5 sm:gap-2.5">
                <!-- Left: Index + Status Badge + Title -->
                <div class="min-w-0 flex-1 flex items-start sm:items-center gap-1.5 sm:gap-2">
                  <span
                    :class="[
                      'shrink-0 text-[11px] font-mono text-muted-foreground/65 tabular-nums pt-0.5 sm:pt-0',
                      itemIndexWidthClass,
                    ]"
                  >
                    {{ String(itemPageStart + idx + 1).padStart(2, '0') }}
                  </span>
                  <span class="inline-flex items-center justify-center gap-1 min-w-[56px] rounded-full border border-border bg-card/90 text-foreground font-medium whitespace-nowrap shrink-0 h-5 px-1.5 text-[10px]">
                    <span
                      :class="[
                        'w-1.5 h-1.5 rounded-full shrink-0',
                        routeActive
                          ? itemStatusMeta(effectiveItemStatus(item)).dot
                          : itemStatusMeta(effectiveItemStatus(item)).dot.replace(' animate-pulse', ''),
                      ]"
                    />
                    {{ itemStatusLabel(item) }}
                  </span>
                  <span class="text-xs sm:text-[13px] font-medium text-foreground leading-snug line-clamp-2 sm:line-clamp-none sm:truncate" :title="item.title || item.viewkey">
                    {{ item.title || item.viewkey }}
                  </span>
                </div>

                <!-- Right: Capsules (Uploader, Quality, Size / Live Speed, Source Link) -->
                <div class="flex flex-wrap items-center sm:justify-end gap-1.5 shrink-0 text-[11px] tabular-nums pl-5 sm:pl-0">
                  <span
                    v-if="showItemUploader && item.uploader && visibleItemUploaderMap[item.id]"
                    class="inline-flex h-[21px] items-center rounded-full border border-border/80 bg-surface-subtle px-2 sm:px-2.5 text-[10px] sm:text-[11px] leading-none text-muted-foreground max-w-28 md:max-w-36"
                    :title="visibleItemUploaderMap[item.id]?.label"
                  >
                    <span v-if="visibleItemUploaderMap[item.id]?.isHandle" class="opacity-65 mr-[1px] shrink-0">@</span>
                    <span class="truncate">{{ visibleItemUploaderMap[item.id]?.label }}</span>
                  </span>

                  <span
                    v-if="item.quality"
                    :class="[
                      'inline-flex items-center rounded-full border px-2 py-0.5 font-mono text-[10px] font-medium',
                      qualityBadgeClass(item.quality),
                    ]"
                  >
                    {{ item.quality }}
                  </span>

                  <template v-if="!isCancelling && (item.status === 'downloading' || item.status === 'remuxing')">
                    <template v-if="item.status === 'remuxing' || transferProgressMap[item.id]?.phase === 'remuxing'">
                      <span
                        v-if="transferProgressMap[item.id]?.hasProgress && transferProgressMap[item.id]?.totalText"
                        class="text-muted-foreground font-mono text-[10px] sm:text-[11px]"
                      >
                        {{ transferProgressMap[item.id]?.doneText }} / {{ transferProgressMap[item.id]?.totalText }}
                      </span>
                      <span
                        v-else-if="transferProgressMap[item.id]?.totalText || transferProgressMap[item.id]?.doneText"
                        class="text-muted-foreground font-mono text-[10px] sm:text-[11px]"
                      >
                        {{ transferProgressMap[item.id]?.totalText || transferProgressMap[item.id]?.doneText }}
                      </span>
                      <span
                        v-if="transferProgressMap[item.id]?.speedText"
                        class="rounded-full bg-violet-500/10 px-1.5 py-0.5 font-mono text-[10px] font-semibold text-violet-600 dark:text-violet-400"
                      >
                        封装 {{ transferProgressMap[item.id]?.speedText }}
                      </span>
                      <span
                        v-else
                        class="rounded-full bg-violet-500/10 px-1.5 py-0.5 text-[10px] font-medium text-violet-600 dark:text-violet-400"
                      >
                        封装 MP4
                      </span>
                      <span
                        v-if="transferProgressMap[item.id]?.hasProgress && transferProgressMap[item.id]?.totalText"
                        class="font-mono font-semibold text-foreground sm:w-11 text-right"
                      >
                        {{ transferProgressMap[item.id]?.pct || 0 }}%
                      </span>
                    </template>
                    <template v-else-if="!transferProgressMap[item.id]?.hasProgress && !transferProgressMap[item.id]?.totalText">
                      <span class="text-muted-foreground text-[11px]">等待响应...</span>
                    </template>
                    <template v-else>
                      <span
                        class="text-muted-foreground font-mono text-[10px] sm:text-[11px]"
                        :title="transferProgressMap[item.id]?.isEstimatedTotal ? 'HLS 分片流无固定文件头大小，总大小为按已下载分片码率动态估算' : undefined"
                      >
                        {{ transferProgressMap[item.id]?.doneText || '0 B' }}
                        <template v-if="transferProgressMap[item.id]?.totalText"> / {{ transferProgressMap[item.id]?.totalText }}</template>
                      </span>
                      <span
                        v-if="transferProgressMap[item.id]?.speedText"
                        class="rounded-full bg-emerald-500/10 px-1.5 py-0.5 font-mono text-[10px] font-semibold text-emerald-600 dark:text-emerald-400"
                      >
                        ↓ {{ transferProgressMap[item.id]?.speedText }}
                      </span>
                      <span
                        v-else-if="!transferProgressMap[item.id]?.totalText"
                        class="text-muted-foreground text-[11px]"
                      >
                        连接中...
                      </span>
                      <span
                        v-if="transferProgressMap[item.id]?.totalText"
                        class="font-mono font-semibold text-foreground sm:w-11 text-right"
                      >
                        {{ transferProgressMap[item.id]?.pct || 0 }}%
                      </span>
                    </template>
                  </template>
                  <template v-else-if="!isCancelling && item.status === 'uploading'">
                    <span
                      v-if="transferProgressMap[item.id]?.hasProgress && transferProgressMap[item.id]?.totalText"
                      class="text-muted-foreground font-mono text-[10px] sm:text-[11px]"
                    >
                      {{ transferProgressMap[item.id]?.doneText }} / {{ transferProgressMap[item.id]?.totalText }}
                    </span>
                    <span v-else-if="item.bytes_total > 0" class="text-muted-foreground font-mono text-[10px] sm:text-[11px]">
                      {{ formatBytes(item.bytes_total) }}
                    </span>
                    <span
                      v-if="transferProgressMap[item.id]?.phase === 'verifying'"
                      class="rounded-full bg-sky-500/10 px-1.5 py-0.5 text-[10px] font-medium text-sky-600 dark:text-sky-400"
                    >
                      校验中
                    </span>
                    <span
                      v-else-if="transferProgressMap[item.id]?.phase === 'queued'"
                      class="rounded-full bg-secondary px-1.5 py-0.5 text-[10px] font-medium text-muted-foreground"
                    >
                      等待槽位
                    </span>
                    <span
                      v-else-if="transferProgressMap[item.id]?.speedText"
                      class="rounded-full bg-amber-500/10 px-1.5 py-0.5 font-mono text-[10px] font-semibold text-amber-700 dark:text-amber-300"
                    >
                      ↑ {{ transferProgressMap[item.id]?.speedText }}
                    </span>
                    <span
                      v-else-if="!transferProgressMap[item.id]?.hasProgress"
                      class="text-muted-foreground text-[11px]"
                    >
                      连接中...
                    </span>
                    <span
                      v-if="transferProgressMap[item.id]?.hasProgress"
                      class="font-mono font-semibold text-foreground sm:w-11 text-right"
                    >
                      {{ transferProgressMap[item.id]?.pct }}%
                    </span>
                  </template>
                  <span v-else-if="item.bytes_total > 0" class="text-muted-foreground font-mono text-[11px] sm:min-w-[54px] sm:text-right">
                    {{ formatBytes(item.bytes_total) }}
                  </span>
                  <span
                    v-else-if="item.bytes_downloaded > 0"
                    class="rounded-full border border-amber-500/25 bg-amber-500/8 px-2 py-0.5 text-[10px] font-mono text-amber-700 dark:text-amber-300"
                    title="磁盘已保留临时断点文件，下载时自动 Range 续传"
                  >
                    断点 {{ formatBytes(item.bytes_downloaded) }}
                  </span>

                  <a
                    v-if="item.page_url || item.viewkey"
                    :href="safeExternalVideoUrl(item.page_url, item.site, item.viewkey)"
                    target="_blank"
                    rel="noopener noreferrer"
                    class="inline-flex h-7 w-7 sm:h-6 sm:w-6 ml-auto sm:ml-0 items-center justify-center rounded-md text-muted-foreground hover:bg-accent hover:text-foreground transition-colors"
                    :title="`打开原视频页 (${item.viewkey || 'PornHub'})`"
                    @click.stop
                  >
                    <svg
                      class="w-3.5 h-3.5"
                      viewBox="0 0 24 24"
                      fill="none"
                      stroke="currentColor"
                      stroke-width="2"
                      stroke-linecap="round"
                      stroke-linejoin="round"
                      aria-hidden="true"
                    >
                      <path d="M15 3h6v6" />
                      <path d="M10 14 21 3" />
                      <path d="M18 13v6a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V8a2 2 0 0 1 2-2h6" />
                    </svg>
                  </a>
                </div>
              </div>

              <div
                v-if="!isCancelling && (item.status === 'downloading' || item.status === 'remuxing' || item.status === 'uploading')"
                class="relative h-1 w-full overflow-hidden rounded-full bg-secondary"
              >
                <div
                  v-if="(item.status === 'remuxing' || (item.status === 'downloading' && transferProgressMap[item.id]?.phase === 'remuxing')) && transferProgressMap[item.id]?.hasProgress && transferProgressMap[item.id]?.totalText"
                  class="h-full w-full bg-violet-500 transition-transform duration-200 ease-out"
                  :style="{ transform: `translateX(-${100 - Math.max(0, Math.min(100, transferProgressMap[item.id]?.pct || 0))}%)` }"
                />
                <div
                  v-else-if="item.status === 'remuxing' || (item.status === 'downloading' && transferProgressMap[item.id]?.phase === 'remuxing')"
                  :class="['h-full w-full bg-violet-500/75', routeActive && 'animate-pulse']"
                />
                <div
                  v-else-if="item.status === 'uploading' && transferProgressMap[item.id]?.phase === 'queued'"
                  class="h-full w-full bg-muted-foreground/20"
                />
                <div
                  v-else-if="item.status === 'uploading' && !transferProgressMap[item.id]?.hasProgress"
                  :class="['h-full w-full bg-primary/80', routeActive && 'animate-pulse']"
                />
                <div
                  v-else-if="item.status === 'downloading' && !transferProgressMap[item.id]?.totalText && !transferProgressMap[item.id]?.speedText"
                  :class="['h-full w-full bg-primary/40', routeActive && 'animate-pulse']"
                />
                <div
                  v-else
                  class="h-full w-full bg-primary transition-transform duration-200 ease-out"
                  :style="{ transform: `translateX(-${100 - Math.max(0, Math.min(100, transferProgressMap[item.id]?.pct || 0))}%)` }"
                />
              </div>

              <div v-if="visibleItemError(item)" class="text-[11px] pl-6 sm:pl-[26px]" :class="jobItemErrorClass(item)">
                {{ visibleItemError(item) }}
              </div>
            </div>
            <div
              v-if="stagedSpacerStyle"
              aria-hidden="true"
              class="job-items-spacer pointer-events-none"
              :style="stagedSpacerStyle"
            />
          </div>

          <div
            v-if="totalItemPages > 1"
            class="pt-1 flex flex-wrap items-center justify-between gap-2 text-[11px] text-muted-foreground tabular-nums"
          >
            <span>
              每页 {{ ITEMS_PER_PAGE }} 项 · 第 {{ safeItemPage }} / {{ totalItemPages }} 页
            </span>
            <div class="flex items-center gap-1.5 sm:gap-1">
              <Button variant="outline" size="xs" class="hidden sm:inline-flex" :disabled="safeItemPage <= 1" @pointerenter="prefetchItemPage(1)" @click="goItemPage(1)">
                首页
              </Button>
              <Button variant="outline" size="xs" class="h-8 sm:h-7" :disabled="safeItemPage <= 1" @pointerenter="prefetchItemPage(safeItemPage - 1)" @click="goItemPage(safeItemPage - 1)">
                <ChevronLeft class="w-3.5 h-3.5" />
                上一页
              </Button>
              <Button variant="outline" size="xs" class="h-8 sm:h-7" :disabled="safeItemPage >= totalItemPages" @pointerenter="prefetchItemPage(safeItemPage + 1)" @click="goItemPage(safeItemPage + 1)">
                下一页
                <ChevronRight class="w-3.5 h-3.5" />
              </Button>
              <Button variant="outline" size="xs" class="hidden sm:inline-flex" :disabled="safeItemPage >= totalItemPages" @pointerenter="prefetchItemPage(totalItemPages)" @click="goItemPage(totalItemPages)">
                末页
              </Button>
            </div>
          </div>
        </div>
      </div>
    </AnimatedCollapse>
  </Card>
</template>

<style scoped>
.job-card {
  overflow-anchor: none;
  contain: layout style;
}

.job-avatar-cluster {
  --cluster-size: 2.25rem;
  --cut-aa: 0.75px;
  width: var(--cluster-size);
  height: var(--cluster-size);
}

@media (min-width: 40rem) {
  .job-avatar-cluster {
    --cluster-size: 2.5rem;
  }
}

.job-avatar-cluster-item {
  position: absolute;
  display: block;
  width: var(--item-size);
  height: var(--item-size);
  border-radius: 9999px;
  overflow: hidden;
  box-sizing: border-box;
}

.job-avatar-cluster-item::after {
  content: '';
  position: absolute;
  inset: 0;
  border-radius: inherit;
  pointer-events: none;
  box-shadow: inset 0 0 0 1px rgba(128, 128, 128, 0.18);
  box-shadow: inset 0 0 0 1px color-mix(in srgb, var(--foreground) 12%, transparent);
}

/* 2-avatar diagonal staggered overlap with crescent cutout */
.job-avatar-cluster--pair {
  --item-size: calc(var(--cluster-size) * 0.65);
  --cut-in: calc(var(--item-size) / 2 + 1.75px);
  --cut-out: calc(var(--cut-in) + var(--cut-aa));
}

.job-avatar-cluster--pair .job-avatar-cluster-item--0 {
  top: 0;
  left: 0;
  z-index: 2;
}

.job-avatar-cluster--pair .job-avatar-cluster-item--1 {
  top: calc(var(--cluster-size) - var(--item-size));
  left: calc(var(--cluster-size) - var(--item-size));
  z-index: 1;
  -webkit-mask-image: radial-gradient(
    circle at calc(var(--cluster-size) * -0.025) calc(var(--cluster-size) * -0.025),
    transparent var(--cut-in),
    #000 var(--cut-out)
  );
  mask-image: radial-gradient(
    circle at calc(var(--cluster-size) * -0.025) calc(var(--cluster-size) * -0.025),
    transparent var(--cut-in),
    #000 var(--cut-out)
  );
}

/* 3-avatar equilateral staggered cluster with intersecting crescent cutouts */
.job-avatar-cluster--trio {
  --item-size: calc(var(--cluster-size) * 0.56);
  --cut-in: calc(var(--item-size) / 2 + 1.5px);
  --cut-out: calc(var(--cut-in) + var(--cut-aa));
}

.job-avatar-cluster--trio .job-avatar-cluster-item--0 {
  top: calc(var(--cluster-size) * 0.0295);
  left: calc(var(--cluster-size) * 0.22);
  z-index: 3;
}

.job-avatar-cluster--trio .job-avatar-cluster-item--1 {
  top: calc(var(--cluster-size) * 0.4105);
  left: 0;
  z-index: 2;
  -webkit-mask-image: radial-gradient(
    circle at calc(var(--cluster-size) * 0.5) calc(var(--cluster-size) * -0.101),
    transparent var(--cut-in),
    #000 var(--cut-out)
  );
  mask-image: radial-gradient(
    circle at calc(var(--cluster-size) * 0.5) calc(var(--cluster-size) * -0.101),
    transparent var(--cut-in),
    #000 var(--cut-out)
  );
}

.job-avatar-cluster--trio .job-avatar-cluster-item--2 {
  top: calc(var(--cluster-size) * 0.4105);
  left: calc(var(--cluster-size) * 0.44);
  z-index: 1;
  -webkit-mask-image:
    radial-gradient(
      circle at calc(var(--cluster-size) * 0.06) calc(var(--cluster-size) * -0.101),
      transparent var(--cut-in),
      #000 var(--cut-out)
    ),
    radial-gradient(
      circle at calc(var(--cluster-size) * -0.16) calc(var(--cluster-size) * 0.28),
      transparent var(--cut-in),
      #000 var(--cut-out)
    );
  mask-image:
    radial-gradient(
      circle at calc(var(--cluster-size) * 0.06) calc(var(--cluster-size) * -0.101),
      transparent var(--cut-in),
      #000 var(--cut-out)
    ),
    radial-gradient(
      circle at calc(var(--cluster-size) * -0.16) calc(var(--cluster-size) * 0.28),
      transparent var(--cut-in),
      #000 var(--cut-out)
    );
  -webkit-mask-composite: source-in;
  mask-composite: intersect;
}

@supports not ((mask-image: radial-gradient(#000, transparent)) and (mask-composite: intersect)) {
  .job-avatar-cluster-item {
    box-shadow: 0 0 0 2px var(--card);
  }
}

.job-details {
  contain: layout paint;
}

.job-items-scroll {
  contain: layout style paint;
}

/* Estimate just the content box while offscreen. Keep the measured size once painted. */
.job-item-compact {
  contain-intrinsic-block-size: auto 3.375rem; /* status, gap, link */
}

@media (min-width: 40rem) {
  .job-item-compact {
    contain-intrinsic-block-size: auto 1.5rem; /* single row with a 24px link */
  }
}

/* Reserve exact offscreen extent for staged rows so the scrollbar appears immediately at final proportion. */
.job-items-spacer {
  --row-compact: calc(3.375rem + 1rem + 2px);
  --row-regular: calc(74px + 1rem + 2px);
  height: calc(
    var(--staged-compact, 0) * var(--row-compact) +
    var(--staged-regular, 0) * var(--row-regular) +
    (var(--staged-compact, 0) + var(--staged-regular, 0) - 1) * 0.375rem
  );
}

@media (min-width: 40rem) {
  .job-items-spacer {
    --row-compact: calc(1.5rem + 1.25rem + 2px);
    --row-regular: calc(74px + 1.25rem + 2px);
  }
}
</style>

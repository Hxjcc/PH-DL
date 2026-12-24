import assert from 'node:assert/strict'
import { afterEach, test, vi } from 'vitest'
import { createPinia } from 'pinia'
import {
  createRenderer,
  nextTick,
  ssrContextKey,
  type Component,
  type ComponentOptions,
  type ComputedRef,
  type Ref,
} from 'vue'
import { createMemoryHistory, createRouter } from 'vue-router'
import { api } from '../src/api/client'
import { EventStreamClient } from '../src/api/ws'
import BaselineScopeFields from '../src/components/BaselineScopeFields.vue'
import JobCard from '../src/components/JobCard.vue'
import DownloadView from '../src/views/DownloadView.vue'
import SettingsView from '../src/views/SettingsView.vue'
import { useAppStore } from '../src/stores/app'
import { resolveJobCategory } from '../src/utils/jobMeta'
import { subscriptionTargetLookup } from '../src/utils/subscriptionTargets'
import { MAX_PAGE_SCOPE, validateSettingsForm } from '../src/utils/formLimits'
import type {
  JobRecord,
  OverviewResponse,
  RuntimeSettings,
  SettingsInput,
  SubscriptionItem,
  SubscriptionsResponse,
  TargetRecord,
  VideoListResponse,
  VideoRecord,
  WsMessage,
} from '../src/types/api'
import { makeJob } from './fixtures'

afterEach(() => {
  vi.restoreAllMocks()
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

function mockSessionStorage(pathname = '/') {
  const browser = Object.assign(new EventTarget(), {
    location: { pathname },
    sessionStorage: {
      getItem: () => null,
      removeItem: () => {},
      setItem: () => {},
    },
    localStorage: {
      getItem: () => null,
      setItem: () => {},
    },
  })
  vi.stubGlobal('window', browser)
  return {
    setPath(next: string) {
      browser.location.pathname = next
    },
  }
}

function startTestEventStream(store: ReturnType<typeof useAppStore>) {
  vi.stubGlobal('WebSocket', class {
    get [Symbol.toStringTag]() { return 'WebSocket' }
    close() {}
  })
  store.startRealtime()
  const socket = (store._wsClient as EventStreamClient).ws!
  return (msg: WsMessage) => socket.onmessage?.(new MessageEvent('message', { data: JSON.stringify(msg) }))
}

const stats = { total: 1, uploaded: 1, downloaded: 0, baseline: 0, published_7d: 0, baseline_missing_metadata: 0 }
const accountCookie = { configured: true, username: 'member', valid: true, message: 'Cookie valid' }
const overview: OverviewResponse = {
  running: false, current_job: null, queued_count: 0,
  account: { username: 'member', avatar_url: '/api/settings/avatar?v=version1' },
  cookie: accountCookie, xh_cookie: accountCookie,
  schedule: { enabled: true, time: '04:00', scan_mode: 'catch_up', next_run_at: null },
  uploader_enabled: true,
  event_loop: { current_ms: 0, avg_ms: 0, max_ms: 0, warning_count: 0, warning_threshold_ms: 250 },
  targets_total: 1, targets_enabled: 1, videos: stats, temp_files_count: 0,
  disk: { free_bytes: 1024, total_bytes: 2048 },
}

const video: VideoRecord = {
  viewkey: 'ph123', site: 'pornhub', title: 'Saved video', uploader: 'member', target_type: 'model',
  video_page_url: 'https://www.pornhub.com/view_video.php?viewkey=ph123', quality: '1080', status: 'uploaded',
  file_size: 1024, duration_seconds: 5, published_at: '', created_at: '', downloaded_at: null, uploaded_at: null,
  local_path: '', remote_path: '', upload_requested: 1,
}
const history: VideoListResponse = {
  items: [video],
  total: 1, page: 1, page_size: 30, stats,
  facets: { sites: ['pornhub'], uploaders: ['member'], uploader_labels: { member: 'Member' }, qualities: ['1080'] },
}

const target: TargetRecord = {
  id: 42, site: 'xhamster', username: 'fragile-tempt', target_type: 'creator', display_name: 'Fragile Tempt',
  avatar_url: 'https://cdn.example/fragile-tempt.jpg', enabled: true, preferred_quality: '1080', created_at: '',
  last_checked_at: null, last_new_count: 0, last_error: '', today_new_date: '2026-12-22', today_new_count: 0,
  video_total_count: 0, video_saved_count: 0, video_baseline_count: 0,
}
const secondTarget: TargetRecord = {
  ...target, id: 43, username: 'second-target', display_name: 'Second Target',
}

const settingsFixture = {
  ph_username: '', ph_password: '', ph_logged_in_username: '', ph_cookie: '',
  xh_username: '', xh_password: '', xh_logged_in_username: '', xh_cookie: '',
  account_avatar_version: '', has_cookie: false, has_xh_cookie: false,
  yescaptcha_enabled: false, yescaptcha_client_key: '',
  yescaptcha_ph_task_type: 'RecaptchaV2EnterpriseTaskProxyless', yescaptcha_xh_task_type: 'RecaptchaV2TaskProxyless',
  yescaptcha_timeout_seconds: 300,
  proxy_url: '', request_timeout: 30, max_retries_page_fetch: 3, retry_delay_base: 2, retry_delay_max: 10,
  page_delay_min: 0.5, page_delay_max: 1.5,
  max_concurrent_downloads: 4, max_concurrent_video_details: 6, max_concurrent_list_pages: 2,
  download_attempts: 3, min_file_size_bytes: 10240, preferred_quality: '', xh_preferred_codec: 'h264',
  upload_batch_size: 1, upload_workers: 3, max_pending_upload_files: 20, min_free_disk_gb: 2,
  uploader_enabled: true,
  rclone_bin: 'rclone', rclone_remote: 'pikpak', rclone_backup_remotes: '', rclone_remote_strategy: 'failover',
  rclone_remote_base_dir: 'Pornhub', rclone_xh_remote_base_dir: 'xHamster',
  rclone_transfers: 1, rclone_checkers: 2, rclone_pikpak_upload_concurrency: 4,
  rclone_pikpak_chunk_size: '32Mi', rclone_drive_chunk_size: '64Mi',
  rclone_drive_stop_on_upload_limit: true, rclone_extra_flags: '', rclone_checksum_mode: 'auto',
  rclone_ignore_checksum: true, rclone_ignore_size: false, rclone_verify_download: false,
  rclone_tpslimit: 0, rclone_tpslimit_burst: 0, rclone_log_level: 'ERROR', rclone_timeout_seconds: 1800,
  schedule_enabled: true, schedule_time: '04:00', update_target_concurrency: 2, update_scan_mode: 'catch_up',
  notify_if_no_updates: false, serverchan_enabled: false, serverchan_send_key: '',
  serverchan_api_url: 'https://sctapi.ftqq.com',
} as unknown as RuntimeSettings

const subscription = (username: string): SubscriptionItem => ({
  site: 'xhamster', type: 'creator', username, display_name: username,
  avatar_url: `https://cdn.example/${username}.jpg`, bound_username: username,
})

function revisionJob(id: number, status: JobRecord['status'], revision: number, resumeCount = 0): JobRecord {
  return { ...makeJob(id, status, { resume_count: resumeCount }), revision }
}

interface TestNode { parent: TestNode | null; children: TestNode[] }
const node = (): TestNode => ({ parent: null, children: [] })
function remove(child: TestNode) {
  if (!child.parent) return
  child.parent.children.splice(child.parent.children.indexOf(child), 1)
  child.parent = null
}
const renderer = createRenderer<TestNode, TestNode>({
  createElement: node, createText: node, createComment: node, remove,
  insert(child, parent, anchor) {
    remove(child)
    const index = anchor ? parent.children.indexOf(anchor) : -1
    parent.children.splice(index < 0 ? parent.children.length : index, 0, child)
    child.parent = parent
  },
  parentNode: child => child.parent,
  nextSibling: child => child.parent?.children[child.parent.children.indexOf(child) + 1] ?? null,
  patchProp() {}, setText() {}, setElementText() {},
})

function createTestApp(view: Component, props?: Record<string, unknown>) {
  return renderer.createApp(view, props).provide(ssrContextKey, {})
}

function setupOnly(component: Component, capture?: (bindings: Record<string, unknown>) => void): Component {
  const options = component as ComponentOptions
  return {
    ...options,
    setup(props, context) {
      const bindings = options.setup?.(props, context) as Record<string, unknown>
      capture?.(bindings)
      return () => null
    },
  }
}

test('history_changed off /history only marks dirty and ensureHistory fetches once on activation', async () => {
  vi.useFakeTimers()
  const storage = mockSessionStorage('/jobs')
  const store = useAppStore(createPinia())
  store.authenticated = true
  store.overview = overview
  store.overviewLoaded = true
  store.setHistoryCache(history)
  const listVideos = vi.spyOn(api, 'listVideos').mockResolvedValue({ ...history, items: [], total: 0 })
  const send = startTestEventStream(store)
  try {
    for (let i = 0; i < 460; i++) send({ type: 'history_changed', ts: '', data: {} })
    await vi.advanceTimersByTimeAsync(500)
    assert.equal(listVideos.mock.calls.length, 0)
    assert.equal(store.historyDirty, true)
    assert.equal(store.hasRouteCache('history'), false)

    storage.setPath('/history')
    await store.ensureRouteData('history')
    await vi.advanceTimersByTimeAsync(500)
    assert.equal(listVideos.mock.calls.length, 1)
    assert.equal(store.historyDirty, false)
    assert.equal(store.hasRouteCache('history'), true)
    assert.deepEqual(store.historyCache?.items, [])
  } finally {
    store.handleUnauthorized()
  }
})

test('history_changed while document is hidden is deferred until the page becomes visible', async () => {
  vi.useFakeTimers()
  mockSessionStorage('/history')
  const documentStub = { visibilityState: 'hidden' }
  vi.stubGlobal('document', documentStub)
  const store = useAppStore(createPinia())
  store.authenticated = true
  store.overview = overview
  store.overviewLoaded = true
  store.setHistoryCache(history)
  const listVideos = vi.spyOn(api, 'listVideos').mockResolvedValue({ ...history, items: [], total: 0 })
  const send = startTestEventStream(store)
  try {
    for (let i = 0; i < 100; i++) send({ type: 'history_changed', ts: '', data: {} })
    await vi.advanceTimersByTimeAsync(500)
    assert.equal(listVideos.mock.calls.length, 0)
    assert.equal(store.historyDirty, true)

    documentStub.visibilityState = 'visible'
    await store.ensureHistory()
    await vi.advanceTimersByTimeAsync(0)
    assert.equal(listVideos.mock.calls.length, 1)
    assert.equal(store.historyDirty, false)
  } finally {
    store.handleUnauthorized()
  }
})

test('history_changed on /history coalesces a 459-event burst into one in-flight and one trailing refresh', async () => {
  vi.useFakeTimers()
  mockSessionStorage('/history')
  const store = useAppStore(createPinia())
  store.authenticated = true
  store.overview = overview
  store.overviewLoaded = true
  store.setHistoryCache(history)
  let release!: (value: VideoListResponse) => void
  const first = new Promise<VideoListResponse>(resolve => { release = resolve })
  const stale: VideoListResponse = { ...history, items: [{ ...video, title: 'stale' }], total: 1 }
  const latest: VideoListResponse = { ...history, items: [{ ...video, title: 'latest' }], total: 2 }
  const listVideos = vi.spyOn(api, 'listVideos')
    .mockImplementationOnce(() => first)
    .mockResolvedValue(latest)
  const send = startTestEventStream(store)
  try {
    send({ type: 'history_changed', ts: '', data: {} })
    await vi.advanceTimersByTimeAsync(0)
    assert.equal(listVideos.mock.calls.length, 1)
    assert.equal(store._historyTrailingRefresh, false)

    for (let i = 0; i < 459; i++) send({ type: 'history_changed', ts: '', data: {} })
    assert.equal(store._historyTrailingRefresh, true)

    release(stale)
    await vi.advanceTimersByTimeAsync(0)
    await vi.advanceTimersByTimeAsync(300)
    await vi.advanceTimersByTimeAsync(0)
    assert.ok(listVideos.mock.calls.length <= 2)
    assert.equal(store.historyCache?.items[0]?.title, 'latest')
    assert.equal(store.historyDirty, false)
  } finally {
    store.handleUnauthorized()
  }
})

test('continuous history_changed stream updates cache progressively instead of starving until events stop', async () => {
  vi.useFakeTimers()
  mockSessionStorage('/history')
  const store = useAppStore(createPinia())
  store.authenticated = true
  store.overview = overview
  store.overviewLoaded = true
  store.setHistoryCache(history)
  let currentTotal = 1
  const listVideos = vi.spyOn(api, 'listVideos').mockImplementation(
    () =>
      new Promise<VideoListResponse>(resolve => {
        const snapshotTotal = currentTotal
        setTimeout(() => {
          resolve({
            ...history,
            items: [{ ...video, title: `video-${snapshotTotal}` }],
            total: snapshotTotal,
          })
        }, 150)
      }),
  )
  const send = startTestEventStream(store)
  try {
    let observedUpdatesDuringBurst = 0
    let lastObservedTotal = store.historyCache?.total ?? 0
    for (let step = 1; step <= 40; step++) {
      currentTotal = step + 1
      send({ type: 'history_changed', ts: '', data: {} })
      await vi.advanceTimersByTimeAsync(100)
      const nowTotal = store.historyCache?.total ?? 0
      if (nowTotal > lastObservedTotal) {
        observedUpdatesDuringBurst++
        lastObservedTotal = nowTotal
      }
    }
    assert.ok(
      observedUpdatesDuringBurst >= 5,
      `expected progressive cache updates during continuous burst, got ${observedUpdatesDuringBurst}`,
    )
    await vi.advanceTimersByTimeAsync(600)
    assert.equal(store.historyCache?.total, 41)
    assert.equal(store.historyDirty, false)
    assert.ok(listVideos.mock.calls.length < 40)
  } finally {
    store.handleUnauthorized()
  }
})

test('a lost terminal WebSocket event is cleaned up by the resync job list', async () => {
  vi.useFakeTimers()
  mockSessionStorage('/jobs')
  const store = useAppStore(createPinia())
  store.authenticated = true
  store.overview = overview
  store.overviewLoaded = true
  store.jobs = [revisionJob(47, 'running', 3)]
  store.scanStatus[47] = { job_id: 47, mode: 'pages', page: 2 }
  store.schedulerStatus[47] = { job_id: 47, level: 'green', free_bytes: 1024 }
  store.liveProgress[986] = {
    job_id: 47, item_id: 986, bytes_downloaded: 10, bytes_total: 100, speed_bps: 5, phase: 'downloading',
  }
  vi.spyOn(api, 'listJobs').mockResolvedValue({ items: [revisionJob(47, 'completed', 4)] })
  vi.spyOn(api, 'overview').mockResolvedValue(overview)
  vi.spyOn(api, 'listTargets').mockResolvedValue({ items: [] })
  vi.spyOn(api, 'listTempFiles').mockResolvedValue({ items: [] })
  vi.spyOn(api, 'listVideos').mockResolvedValue(history)
  vi.spyOn(api, 'getLogs').mockResolvedValue({ items: [] })
  const send = startTestEventStream(store)
  try {
    send({ type: 'resync_required', data: {} })
    await vi.advanceTimersByTimeAsync(1300)
    await vi.advanceTimersByTimeAsync(0)
    assert.equal(store.jobs.find((job) => job.id === 47)?.status, 'completed')
    assert.equal(store.scanStatus[47], undefined)
    assert.equal(store.schedulerStatus[47], undefined)
    assert.deepEqual(store.liveProgress, {})
  } finally {
    store.handleUnauthorized()
  }
})

test('a terminal snapshot does not clear telemetry for a newer active resume', async () => {
  vi.useFakeTimers()
  mockSessionStorage('/jobs')
  const store = useAppStore(createPinia())
  store.authenticated = true
  store.overview = { ...overview, running: true, current_job: revisionJob(48, 'running', 7, 1) }
  store.overviewLoaded = true
  store.jobs = [revisionJob(48, 'completed', 6, 0)]
  store.scanStatus[48] = { job_id: 48, mode: 'pages', page: 1 }
  store.schedulerStatus[48] = { job_id: 48, level: 'green', free_bytes: 1024 }
  store.liveProgress[77] = {
    job_id: 48, item_id: 77, bytes_downloaded: 4, bytes_total: 8, speed_bps: 1, phase: 'downloading',
  }
  vi.spyOn(api, 'listJobs').mockResolvedValue({ items: [revisionJob(48, 'completed', 6, 0)] })
  try {
    await store.refreshJobs()
    assert.equal(store.jobs[0]?.status, 'completed')
    assert.equal(store.overview.current_job?.status, 'running')
    assert.ok(store.scanStatus[48])
    assert.ok(store.schedulerStatus[48])
    assert.ok(store.liveProgress[77])
  } finally {
    store.handleUnauthorized()
  }
})

test('a late overview cannot revert a newer completed job and triggers one catch-up fetch', async () => {
  vi.useFakeTimers()
  mockSessionStorage('/jobs')
  const store = useAppStore(createPinia())
  store.authenticated = true
  store.overview = overview
  store.overviewLoaded = true
  const completed = revisionJob(47, 'completed', 2)
  vi.spyOn(api, 'listJobs').mockResolvedValue({ items: [completed] })
  await store.refreshJobs()
  assert.equal(store.jobs[0]?.status, 'completed')

  const staleOverview: OverviewResponse = {
    ...overview, running: true, current_job: revisionJob(47, 'running', 1),
  }
  const freshOverview: OverviewResponse = { ...overview, running: false, current_job: null }
  const getOverview = vi.spyOn(api, 'overview')
    .mockResolvedValueOnce(staleOverview)
    .mockResolvedValue(freshOverview)
  try {
    await store.refreshOverview()
    assert.equal(getOverview.mock.calls.length, 1)
    assert.equal(store.jobs[0]?.status, 'completed')
    assert.equal(store.overview?.current_job, null)
    assert.equal(store.overview?.running, false)

    await vi.advanceTimersByTimeAsync(350)
    await vi.advanceTimersByTimeAsync(0)
    assert.equal(getOverview.mock.calls.length, 2)
    assert.equal(store.overview?.current_job, null)
    assert.equal(store.overview?.running, false)
  } finally {
    store.handleUnauthorized()
  }
})

test('a late target list cannot overwrite a local rename or resurrect a deleted row', async () => {
  vi.useFakeTimers()
  mockSessionStorage('/targets')
  const store = useAppStore(createPinia())
  store.authenticated = true
  store.setTargetsCache([target, secondTarget])
  let release!: (value: { items: TargetRecord[] }) => void
  const listTargets = vi.spyOn(api, 'listTargets')
    .mockImplementationOnce(() => new Promise(resolve => { release = resolve }))
    .mockResolvedValue({ items: [{ ...target, display_name: 'updated' }] })
  try {
    const pending = store.refreshTargets()
    await vi.advanceTimersByTimeAsync(0)
    assert.equal(listTargets.mock.calls.length, 1)

    store.setTargetsCache([{ ...target, display_name: 'updated' }])
    assert.equal(store.targetsMutationVersion, 2)

    release({ items: [target, secondTarget] })
    await pending
    await vi.advanceTimersByTimeAsync(0)
    assert.deepEqual(store.targetsCache?.map((item) => [item.id, item.display_name]), [[target.id, 'updated']])
    assert.equal(store.targetsMutationVersion, 2)

    await vi.advanceTimersByTimeAsync(250)
    await vi.advanceTimersByTimeAsync(0)
    assert.equal(listTargets.mock.calls.length, 2)
    assert.deepEqual(store.targetsCache?.map((item) => [item.id, item.display_name]), [[target.id, 'updated']])
  } finally {
    store.handleUnauthorized()
  }
})

test('subscriptions_changed invalidates an in-flight xHamster request and forces a fresh fetch', async () => {
  vi.useFakeTimers()
  mockSessionStorage('/jobs')
  const store = useAppStore(createPinia())
  store.authenticated = true
  store.overviewLoaded = true
  let release!: (value: SubscriptionsResponse) => void
  const first = new Promise<SubscriptionsResponse>(resolve => { release = resolve })
  const subscriptions = vi.spyOn(api, 'subscriptions')
    .mockImplementationOnce(() => first)
    .mockResolvedValueOnce({
      site: 'xhamster', username: 'second', subscriptions: [subscription('second')], complete: true,
    })
  const send = startTestEventStream(store)
  try {
    const pending = store.loadSubscriptions('', false, 'xhamster')
    await vi.advanceTimersByTimeAsync(0)
    assert.equal(subscriptions.mock.calls.length, 1)

    send({ type: 'subscriptions_changed', ts: '', data: {} })
    release({ site: 'xhamster', username: 'first', subscriptions: [subscription('first')], complete: true })
    await vi.advanceTimersByTimeAsync(0)
    const firstResult = await pending
    assert.equal(firstResult.username, 'first')
    assert.equal(store.getCachedSubscriptions('', 'xhamster'), null)
    assert.deepEqual(store.subscriptionsCache, {})

    const secondResult = await store.loadSubscriptions('', false, 'xhamster')
    await vi.advanceTimersByTimeAsync(0)
    assert.equal(subscriptions.mock.calls.length, 2)
    assert.equal(secondResult.fromCache, false)
    assert.equal(secondResult.username, 'second')
    assert.equal(secondResult.subscriptions[0]?.username, 'second')
    assert.equal(store.getCachedSubscriptions('', 'xhamster')?.username, 'second')
  } finally {
    store.handleUnauthorized()
  }
})

test('subscription cache invalidation is isolated per site', async () => {
  vi.useFakeTimers()
  mockSessionStorage('/jobs')
  const store = useAppStore(createPinia())
  store.authenticated = true
  vi.spyOn(api, 'subscriptions')
    .mockResolvedValueOnce({
      site: 'pornhub', username: 'member', complete: true,
      subscriptions: [{ site: 'pornhub', type: 'model', username: 'ph-sub', display_name: 'PH Sub', avatar_url: 'https://cdn.example/ph.jpg' }],
    })
    .mockResolvedValueOnce({
      site: 'xhamster', username: 'member', complete: true, subscriptions: [subscription('xh-sub')],
    })
  try {
    await store.loadSubscriptions('member', false, 'pornhub')
    await vi.advanceTimersByTimeAsync(0)
    await store.loadSubscriptions('', false, 'xhamster')
    await vi.advanceTimersByTimeAsync(0)
    assert.ok(store.getCachedSubscriptions('member', 'pornhub'))
    assert.ok(store.getCachedSubscriptions('', 'xhamster'))

    store.clearSubscriptionsCache('xhamster')
    assert.ok(store.getCachedSubscriptions('member', 'pornhub'))
    assert.equal(store.getCachedSubscriptions('', 'xhamster'), null)
    assert.equal(store.subscriptionsVersion.pornhub, 0)
    assert.equal(store.subscriptionsVersion.xhamster, 1)
  } finally {
    store.handleUnauthorized()
  }
})

test('check_updates with export links is categorized as an update check, not a pure export', () => {
  const checkUpdates = {
    kind: 'check_updates', params: { target_ids: [1] }, has_export_text: true,
    export_text: 'https://www.pornhub.com/view_video.php?viewkey=ph123',
  } satisfies Partial<JobRecord>
  assert.equal(resolveJobCategory(checkUpdates).key, 'check_updates')
  assert.equal(resolveJobCategory(checkUpdates).group, 'update')
  const pureExport = {
    kind: 'manual_urls', params: { export_only: true }, has_export_text: true,
    export_text: 'https://www.pornhub.com/view_video.php?viewkey=ph123',
  } satisfies Partial<JobRecord>
  assert.equal(resolveJobCategory(pureExport).key, 'export')
})

test('JobCard keeps check_updates as a check task even when export links are attached', async () => {
  const pinia = createPinia()
  const store = useAppStore(pinia)
  store.authenticated = true
  const job = {
    ...makeJob(9, 'completed', { target_ids: [1] }), kind: 'check_updates' as const,
    has_export_text: true, export_text: 'https://www.pornhub.com/view_video.php?viewkey=ph123',
  }
  let bindings!: Record<string, unknown>
  const app = createTestApp(setupOnly(JobCard, (x) => { bindings = x }), { job }).use(pinia)
  app.mount(node())
  try {
    assert.equal((bindings.isExportJob as ComputedRef<boolean>).value, false)
    assert.equal((bindings.hasNoJobItems as ComputedRef<boolean>).value, true)
    assert.equal((bindings.hasExportText as ComputedRef<boolean>).value, true)
  } finally {
    app.unmount()
    store.handleUnauthorized()
  }
})

test('baseline scope range accepts 10000, rejects 10001/empty/reversed, and never rewrites valid values', async () => {
  let bindings!: Record<string, unknown>
  const app = createTestApp(setupOnly(BaselineScopeFields, (x) => { bindings = x }), { modelValue: 'all' })
  app.mount(node())
  try {
    const mode = bindings.mode as Ref<string>
    const startPage = bindings.startPage as Ref<number | ''>
    const endPage = bindings.endPage as Ref<number | ''>
    const rangeError = bindings.rangeError as ComputedRef<string>
    mode.value = 'range'
    startPage.value = 1
    endPage.value = MAX_PAGE_SCOPE
    await nextTick()
    assert.equal(rangeError.value, '')
    assert.equal(startPage.value, 1)
    assert.equal(endPage.value, MAX_PAGE_SCOPE)

    endPage.value = MAX_PAGE_SCOPE + 1
    await nextTick()
    assert.match(rangeError.value, /结束页必须为 1 到 10000 之间的整数/)
    assert.equal(endPage.value, MAX_PAGE_SCOPE + 1)

    startPage.value = ''
    endPage.value = 3
    await nextTick()
    assert.match(rangeError.value, /起始页不能为空/)

    startPage.value = 5
    endPage.value = 4
    await nextTick()
    assert.match(rangeError.value, /结束页不能小于起始页/)

    startPage.value = MAX_PAGE_SCOPE
    endPage.value = MAX_PAGE_SCOPE
    await nextTick()
    assert.equal(rangeError.value, '')
    assert.equal((bindings.pages as ComputedRef<string>).value, '10000-10000')
  } finally {
    app.unmount()
  }
})

test('download scope validation enforces 1..10000 without silently clamping typed pages', async () => {
  const pinia = createPinia()
  const store = useAppStore(pinia)
  store.authenticated = true
  let bindings!: Record<string, unknown>
  const app = createTestApp(setupOnly(DownloadView, (x) => { bindings = x })).use(pinia)
  app.mount(node())
  try {
    const pageMode = bindings.pageMode as Ref<'all' | 'range'>
    const pageStart = bindings.pageStart as Ref<number | ''>
    const pageEnd = bindings.pageEnd as Ref<number | ''>
    const videoMode = bindings.videoMode as Ref<'scan' | 'specific'>
    const specificPage = bindings.specificPage as Ref<number | ''>
    const form = bindings.form as { pages: string; videos: string }
    const scopeError = bindings.downloadScopeError as ComputedRef<string>
    const cannotSubmit = bindings.cannotSubmit as ComputedRef<boolean>

    pageMode.value = 'range'
    pageStart.value = 1
    pageEnd.value = MAX_PAGE_SCOPE
    await nextTick()
    assert.equal(scopeError.value, '')
    assert.equal(form.pages, '1-10000')
    assert.equal(pageEnd.value, MAX_PAGE_SCOPE)
    assert.equal(cannotSubmit.value, false)

    pageEnd.value = MAX_PAGE_SCOPE + 1
    await nextTick()
    assert.match(scopeError.value, /结束页必须为 1 到 10000 之间的整数/)
    assert.equal(pageEnd.value, MAX_PAGE_SCOPE + 1)
    assert.equal(cannotSubmit.value, true)

    pageStart.value = ''
    pageEnd.value = 5
    await nextTick()
    assert.match(scopeError.value, /起始页不能为空/)

    pageStart.value = 6
    pageEnd.value = 5
    await nextTick()
    assert.match(scopeError.value, /结束页不能小于起始页/)

    pageMode.value = 'all'
    videoMode.value = 'specific'
    specificPage.value = MAX_PAGE_SCOPE
    await nextTick()
    assert.equal((bindings.specificPageError as ComputedRef<string>).value, '')
    specificPage.value = MAX_PAGE_SCOPE + 1
    await nextTick()
    assert.match((bindings.specificPageError as ComputedRef<string>).value, /指定视频页码必须为 1 到 10000 之间的整数/)
    specificPage.value = ''
    await nextTick()
    assert.match((bindings.specificPageError as ComputedRef<string>).value, /指定视频页码不能为空/)
    assert.equal(cannotSubmit.value, true)
  } finally {
    app.unmount()
    store.handleUnauthorized()
  }
})

test('settings form validation accepts backend limits and rejects boundary+1 and empty values', async () => {
  const pinia = createPinia()
  const store = useAppStore(pinia)
  store.authenticated = true
  store.settingsCache = settingsFixture
  const router = createRouter({
    history: createMemoryHistory(),
    routes: [{ path: '/settings', name: 'settings', component: SettingsView }],
  })
  await router.push('/settings')
  let bindings!: Record<string, unknown>
  const app = createTestApp(setupOnly(SettingsView, (x) => { bindings = x })).use(pinia).use(router)
  app.mount(node())
  try {
    const form = bindings.form as Ref<SettingsInput>
    const errors = bindings.validationErrors as ComputedRef<Array<{ field: string; message: string }>>
    form.value.page_delay_min = 10
    form.value.page_delay_max = 20
    form.value.retry_delay_base = 30
    form.value.retry_delay_max = 120
    form.value.min_free_disk_gb = 500
    await nextTick()
    assert.equal(errors.value.length, 0)

    form.value.min_free_disk_gb = 500.5
    assert.ok(errors.value.some((issue) => issue.field === 'min_free_disk_gb'))
    form.value.min_free_disk_gb = 500

    form.value.page_delay_min = 10.1
    assert.ok(errors.value.some((issue) => issue.field === 'page_delay_min'))
    form.value.page_delay_min = 10

    form.value.page_delay_max = 9
    assert.ok(errors.value.some((issue) => /最小间隔不能大于最大间隔/.test(issue.message)))
    form.value.page_delay_max = 20

    form.value.retry_delay_base = 30
    form.value.retry_delay_max = 29
    assert.ok(errors.value.some((issue) => /基础退避不能大于最大退避/.test(issue.message)))
    form.value.retry_delay_max = 120

    form.value.min_free_disk_gb = ''
    assert.ok(errors.value.some((issue) => issue.field === 'min_free_disk_gb' && /不能为空/.test(issue.message)))
    form.value.min_free_disk_gb = 500
    assert.equal(errors.value.length, 0)

    const notify = vi.spyOn(store, 'notify').mockImplementation(() => {})
    const saveSettings = vi.spyOn(api, 'saveSettings')
    form.value.page_delay_max = 20.5
    await (bindings.saveAll as () => Promise<void>)()
    assert.equal(saveSettings.mock.calls.length, 0)
    assert.match(String(notify.mock.calls[0]?.[0]), /翻页最大间隔（page_delay_max）/)
  } finally {
    app.unmount()
    store.handleUnauthorized()
  }
})

test('validateSettingsForm reports empty numeric fields without flagging numeric bounds that match the backend', () => {
  const base: Partial<SettingsInput> = {
    page_delay_min: 0,
    page_delay_max: 20,
    retry_delay_base: 0,
    retry_delay_max: 120,
    min_free_disk_gb: 0,
    request_timeout: 5,
    max_retries_page_fetch: 0,
    max_concurrent_downloads: 16,
    max_pending_upload_files: 200,
    rclone_timeout_seconds: 86400,
    schedule_enabled: true,
    schedule_time: '23:59',
  }
  assert.deepEqual(validateSettingsForm(base), [])
  assert.deepEqual(
    validateSettingsForm({ ...base, page_delay_max: 20.1, retry_delay_base: 30, retry_delay_max: 120 }).map((issue) => issue.field),
    ['page_delay_max'],
  )
  assert.deepEqual(
    validateSettingsForm({ ...base, page_delay_min: '', min_free_disk_gb: '' }).map((issue) => issue.field),
    ['page_delay_min', 'min_free_disk_gb'],
  )
  assert.ok(validateSettingsForm({ ...base, max_concurrent_downloads: 17 }).some((issue) => issue.field === 'max_concurrent_downloads'))
  assert.ok(validateSettingsForm({ ...base, max_concurrent_downloads: 1.5 }).some((issue) => issue.field === 'max_concurrent_downloads'))
})

test('subscription removal matches canonical site and type, including only the bound user', () => {
  const targets: TargetRecord[] = [
    target,
    { ...target, id: 43, target_type: 'channel' },
    { ...target, id: 44, target_type: 'users' },
    { ...target, id: 45, target_type: 'users', username: 'linked' },
    { ...target, id: 46, target_type: 'channel', username: 'linked' },
    { ...target, id: 47, target_type: 'model', site: 'pornhub' },
  ]
  const xh = subscriptionTargetLookup('xhamster', targets)
  const sub: SubscriptionItem = { username: target.username.toUpperCase(), type: 'pornstar', avatar_url: '', display_name: '' }
  assert.deepEqual(xh(sub).map(t => t.id), [42])
  assert.deepEqual(xh({ ...sub, bound_username: 'linked' }).map(t => t.id), [42, 45])
  assert.deepEqual(xh({ ...sub, type: 'user' }).map(t => t.id), [44])
  assert.deepEqual(xh({ ...sub, type: 'channel', bound_username: 'linked' }).map(t => t.id), [43])
  assert.deepEqual(subscriptionTargetLookup('pornhub', targets)(sub).map(t => t.id), [47])
  assert.deepEqual(subscriptionTargetLookup('xhamster', [target])({ ...sub, type: 'users' }), [])
})

test('unsubscribeSubscription, deleteTarget(unsubscribe), and removeCachedSubscription sync subscription state cleanly', async () => {
  mockSessionStorage('/targets')
  const fetchMock = vi.fn<typeof fetch>()
    .mockResolvedValueOnce(Response.json({ ok: true, status: 'unsubscribed', message: 'Unsubscribed', removed_target_ids: [7] }))
    .mockResolvedValueOnce(Response.json({ deleted: true, unsubscribe: { ok: true, status: 'unsubscribed', message: 'Removed' } }))
    .mockResolvedValueOnce(Response.json({ deleted: true }))
  vi.stubGlobal('fetch', fetchMock)

  const unsubRes = await api.unsubscribeSubscription({
    site: 'xhamster',
    type: 'users',
    username: 'scarlettxxx1',
    entities: [{ entity_model: 'userModel', entity_id: 314739930 }],
    remove_target: true,
  })
  assert.equal(unsubRes.ok, true)
  assert.deepEqual(unsubRes.removed_target_ids, [7])
  assert.equal(fetchMock.mock.calls[0][0], '/api/subscriptions/unsubscribe')
  assert.equal((fetchMock.mock.calls[0][1] as RequestInit).method, 'POST')

  const delWithUnsub = await api.deleteTarget(12, { unsubscribe: true })
  assert.equal(delWithUnsub.deleted, true)
  assert.equal(delWithUnsub.unsubscribe?.ok, true)
  assert.equal(fetchMock.mock.calls[1][0], '/api/targets/12?unsubscribe=true')
  assert.equal((fetchMock.mock.calls[1][1] as RequestInit).method, 'DELETE')

  const delPlain = await api.deleteTarget(13)
  assert.equal(delPlain.deleted, true)
  assert.equal(fetchMock.mock.calls[2][0], '/api/targets/13')

  const store = useAppStore(createPinia())
  store.subscriptionsCache = {
    'xhamster:self': {
      site: 'xhamster',
      username: 'NativePea222',
      fetchedAt: Date.now(),
      subscriptions: [
        { site: 'xhamster', type: 'creator', username: 'maiski', display_name: 'Maiski', avatar_url: '', bound_username: 'maiski' },
        { site: 'xhamster', type: 'users', username: 'scarlettxxx1', display_name: 'scarlettxxx1', avatar_url: '', bound_username: '' },
      ],
    },
  }
  store.removeCachedSubscription('xhamster', 'users', 'scarlettxxx1')
  assert.deepEqual(
    store.subscriptionsCache['xhamster:self']?.subscriptions.map((s) => s.username),
    ['maiski'],
  )
})

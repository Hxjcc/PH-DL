import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { afterEach, test, vi } from 'vitest'
import { createPinia } from 'pinia'
import * as Vue from 'vue'
import { createRenderer, defineComponent, h, KeepAlive, nextTick, ref, ssrContextKey, type Component, type ComponentOptions, type Ref } from 'vue'
import { compileScript, compileTemplate, parse as parseSfc } from 'vue/compiler-sfc'
import { createMemoryHistory, createRouter } from 'vue-router'
import { api } from '../src/api/client'
import JobCard from '../src/components/JobCard.vue'
import Button from '../src/components/ui/Button.vue'
import Select from '../src/components/ui/Select.vue'
import VideoPlaybackDialog from '../src/components/VideoPlaybackDialog.vue'
import { useCloseOnExternalScroll } from '../src/composables/useCloseOnExternalScroll'
import { useAppStore } from '../src/stores/app'
import { SESSION_CACHE_KEY } from '../src/stores/sessionCache'
import { buildHistoryQueryKey } from '../src/utils/historyCache'
import type { JobRecord, LogEntry, TargetRecord, VideoListResponse, VideoRecord } from '../src/types/api'
import DownloadView from '../src/views/DownloadView.vue'
import HistoryView from '../src/views/HistoryView.vue'
import JobsView from '../src/views/JobsView.vue'
import LogsView from '../src/views/LogsView.vue'
import TargetsView from '../src/views/TargetsView.vue'
import { makeJob, makeJobItem } from './fixtures'

interface PlayerFixture {
  options: { url: string; customType?: Record<string, (video: HTMLVideoElement, url: string) => void> }
  video: { currentTime: number; paused: boolean }
  fire: (name: string) => void
}
const players = vi.hoisted(() => [] as PlayerFixture[])
const hlsConfigs = vi.hoisted(() => [] as Record<string, unknown>[])

vi.mock('artplayer', () => {
  class TestPlayer {
    private events = new Map<string, (() => void)[]>()
    video = {
      currentTime: 0, duration: 120, paused: true, muted: false, volume: 0.8, playbackRate: 1,
      pause() {}, removeAttribute() {}, load() {},
    }
    constructor(public options: PlayerFixture['options']) { players.push(this) }
    on(name: string, handler: () => void) { this.events.set(name, [...(this.events.get(name) ?? []), handler]) }
    once(name: string, handler: () => void) { this.on(name, handler) }
    fire(name: string) { for (const handler of this.events.get(name) ?? []) handler() }
    async play() { this.video.paused = false }
    destroy() {}
  }
  return { default: TestPlayer }
})

vi.mock('hls.js', () => ({ default: class TestHls {
  static Events = { ERROR: 'error' }
  static isSupported() { return true }
  constructor(config: Record<string, unknown>) { hlsConfigs.push(config) }
  loadSource() {}
  attachMedia() {}
  on() {}
  destroy() {}
} }))

afterEach(() => {
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
  vi.useRealTimers()
  players.length = 0
  hlsConfigs.length = 0
})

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

function keptAlive(view: Component, active: Ref<boolean>) {
  const inactive = defineComponent({ render: () => null })
  return defineComponent({ render: () => h(KeepAlive, null, { default: () => h(active.value ? view : inactive) }) })
}

test('only successful asset responses get immutable caching and boot uses the storage key', () => {
  const html = readFileSync(new URL('../index.html', import.meta.url), 'utf8')
  assert.equal(html.match(/sessionStorage\.getItem\('([^']+)'\)/)?.[1], SESSION_CACHE_KEY)
  const nginx = readFileSync(new URL('../nginx.conf', import.meta.url), 'utf8')
  const assetMap = nginx.match(/map \$status \$phdl_asset_cache_control \{([^}]+)\}/)?.[1] ?? ''
  assert.match(assetMap, /default\s+"no-store";/)
  assert.deepEqual([...assetMap.matchAll(/(\d{3})\s+"[^"]*immutable"/g)].map(match => match[1]), ['200', '206', '304'])
  assert.match(nginx, /location \/assets\/ \{[^}]+try_files \$uri =404;[^}]+Cache-Control \$phdl_asset_cache_control always;/s)
})

test('a filtered history page quietly refreshes once and normalizes its route when the last page changes', async () => {
  vi.useFakeTimers()
  const pinia = createPinia()
  const store = useAppStore(pinia)
  store.authenticated = true
  const active = ref(true)
  const router = createRouter({ history: createMemoryHistory(), routes: [{ path: '/history', name: 'history', component: HistoryView }] })
  const response: VideoListResponse = {
    items: [], total: 65, page: 3, page_size: 30,
    stats: { total: 65, uploaded: 65, downloaded: 0, baseline: 0, published_7d: 0, baseline_missing_metadata: 0 },
    facets: { sites: ['xhamster'], uploaders: [], uploader_labels: {}, qualities: [] },
  }
  const list = vi.spyOn(api, 'listVideos')
    .mockResolvedValueOnce(response)
    .mockResolvedValue({ ...response, page: 2, total: 35 })
  await router.push('/history?site=xhamster&status=uploaded&page=3')
  const app = createTestApp(keptAlive(setupOnly(HistoryView), active)).use(pinia).use(router)
  app.mount(node())
  try {
    await vi.advanceTimersByTimeAsync(0)
    assert.equal(list.mock.calls.length, 1)
    store._historyChanged()
    store._historyChanged()
    await vi.advanceTimersByTimeAsync(180)
    assert.equal(list.mock.calls.length, 2)
    assert.deepEqual(list.mock.calls[1]?.[0], {
      site: 'xhamster', uploader: '', status: 'uploaded', search: '', quality: '', time_range: '',
      sort_by: 'activity', page: 3, page_size: 30, include_meta: true,
    })
    assert.deepEqual(router.currentRoute.value.query, { site: 'xhamster', status: 'uploaded', page: '2' })
    store._historyChanged()
    active.value = false
    await vi.advanceTimersByTimeAsync(500)
    assert.equal(list.mock.calls.length, 2)
  } finally {
    app.unmount()
    store.handleUnauthorized()
  }
})

test('a deactivated floating control closes and releases its captured scroll listener', async () => {
  const browser = Object.assign(new EventTarget(), { scrollX: 0, scrollY: 0 })
  const removeListener = vi.spyOn(browser, 'removeEventListener')
  vi.stubGlobal('window', browser)
  const open = ref(true)
  const control = defineComponent({ setup() { useCloseOnExternalScroll(open); return () => null } })
  const active = ref(true)
  const app = createTestApp(keptAlive(control, active))
  app.mount(node())
  try {
    active.value = false
    await nextTick()
    assert.equal(open.value, false)
    assert.equal(removeListener.mock.calls[0]?.[0], 'scroll')
    assert.equal(removeListener.mock.calls[0]?.[2], true)
  } finally {
    app.unmount()
  }
})

test.each([
  ['downloads', DownloadView, '/downloads', ['subsModalOpen']],
  ['targets', TargetsView, '/targets', ['subsModalOpen', 'addModalOpen', 'baselineModalOpen', 'editModalOpen']],
] as const)('deactivating %s clears the view dialogs', async (_label, view, path, dialogNames) => {
  const pinia = createPinia()
  const router = createRouter({ history: createMemoryHistory(), routes: [{ path, component: view }] })
  const active = ref(true)
  let dialogs: Ref<boolean>[] = []
  const headless = setupOnly(view, bindings => { dialogs = dialogNames.map(name => bindings[name] as Ref<boolean>) })
  await router.push(path)
  const app = createTestApp(keptAlive(headless, active)).use(pinia).use(router)
  app.mount(node())
  try {
    for (const dialog of dialogs) dialog.value = true
    active.value = false
    await nextTick()
    assert.ok(dialogs.every(dialog => !dialog.value))
  } finally {
    app.unmount()
  }
})

test('quick targets consume the wheel only when the rail can move in the requested direction', async () => {
  const pinia = createPinia()
  const router = createRouter({ history: createMemoryHistory(), routes: [{ path: '/', component: DownloadView }] })
  let wheel!: (event: WheelEvent) => void
  const view = setupOnly(DownloadView, bindings => { wheel = bindings.handleQuickTargetsWheel as typeof wheel })
  await router.push('/')
  const app = createTestApp(view).use(pinia).use(router)
  app.mount(node())
  try {
    for (const [start, delta, expected, prevented] of [[0, -20, 0, 0], [100, 20, 100, 0], [100, -20, 80, 1], [0, 20, 20, 1]]) {
      const rail = { scrollWidth: 200, clientWidth: 100, scrollLeft: start }
      const preventDefault = vi.fn()
      wheel({ currentTarget: rail, deltaX: 0, deltaY: delta, preventDefault } as unknown as WheelEvent)
      assert.equal(preventDefault.mock.calls.length, prevented)
      assert.equal(rail.scrollLeft, expected)
    }
  } finally {
    app.unmount()
  }
})

test('a playback 410 obtains a fresh relay once and restores quality and position', async () => {
  vi.stubGlobal('document', new EventTarget())
  const relay = (name: string, quality: string) => ({ relay_url: `/api/videos/fixture/${name}`, quality })
  const playback = vi.spyOn(api, 'videoPlayback')
    .mockResolvedValueOnce({ format: 'mp4', sources: [relay('initial', '1080p'), relay('other', '720p')] })
    .mockResolvedValue({ format: 'mp4', sources: [relay('other-fresh', '720p'), relay('fresh', '1080p')] })
  const probe = vi.spyOn(api, 'playbackRelayStatus').mockResolvedValue(410)
  const view = setupOnly(VideoPlaybackDialog, bindings => { (bindings.mountPoint as Ref<object>).value = {} })
  const app = createTestApp(view, { video: { viewkey: 'fixture', video_page_url: '' } as VideoRecord })
  app.mount(node())
  try {
    await vi.waitFor(() => assert.equal(players.length, 1))
    players[0].fire('video:canplay')
    players[0].video.currentTime = 42
    players[0].fire('video:error')
    await vi.waitFor(() => assert.equal(players.length, 2))
    players[1].fire('video:loadedmetadata')
    assert.equal(players[1].options.url, '/api/videos/fixture/fresh')
    assert.equal(players[1].video.currentTime, 42)
    players[1].fire('video:error')
    await Promise.resolve()
    assert.equal(playback.mock.calls.length, 2)
    assert.equal(probe.mock.calls.length, 1)
  } finally {
    app.unmount()
  }
})

test('HLS playback limits browser back buffer to one minute', async () => {
  vi.stubGlobal('document', new EventTarget())
  vi.spyOn(api, 'videoPlayback').mockResolvedValue({
    format: 'hls', sources: [{ relay_url: '/api/videos/fixture/playlist.m3u8', quality: '720p' }],
  })
  const view = setupOnly(VideoPlaybackDialog, bindings => { (bindings.mountPoint as Ref<object>).value = {} })
  const app = createTestApp(view, { video: { viewkey: 'fixture', video_page_url: '' } as VideoRecord })
  app.mount(node())
  try {
    await vi.waitFor(() => assert.equal(players.length, 1))
    const player = players[0]
    player.options.customType!.m3u8(player.video as HTMLVideoElement, player.options.url)
    assert.equal(hlsConfigs.length, 1)
    assert.equal(hlsConfigs[0].backBufferLength, 60)
    assert.equal(hlsConfigs[0].maxBufferLength, 30)
    assert.equal(hlsConfigs[0].maxMaxBufferLength, 60)
  } finally {
    app.unmount()
  }
})

test('a summary exports the original TXT using the full job only on demand', async () => {
  const pinia = createPinia()
  const store = useAppStore(pinia)
  store.authenticated = true
  const job = { ...makeJob(42, 'completed', { export_only: true, batch_name: 'Batch' }), has_export_text: true }
  const detail = vi.spyOn(api, 'getJob').mockResolvedValue({
    items: [], job: { ...job, params: { ...job.params, keywords: 'fixture' }, export_text: 'https://example.test/clip\n' },
  })
  const anchor = { href: '', download: '', click: vi.fn() }
  vi.stubGlobal('document', { createElement: () => anchor })
  const createUrl = vi.spyOn(URL, 'createObjectURL').mockReturnValue('blob:fixture')
  const revokeUrl = vi.spyOn(URL, 'revokeObjectURL').mockImplementation(() => {})
  let download!: () => Promise<void>
  const view = setupOnly(JobCard, bindings => { download = bindings.downloadExportTxt as typeof download })
  const app = createTestApp(view, { job }).use(pinia)
  app.mount(node())
  try {
    assert.equal(detail.mock.calls.length, 0)
    await download()
    assert.deepEqual(detail.mock.calls, [[42, { page: 1, page_size: 1, include_export: true }]])
    const blob = createUrl.mock.calls[0][0]
    assert.ok(blob instanceof Blob)
    assert.equal(await blob.text(), 'https://example.test/clip\n')
    assert.equal(anchor.download, 'Batch_KWfixture.txt')
    assert.equal(anchor.click.mock.calls.length, 1)
    assert.deepEqual(revokeUrl.mock.calls, [['blob:fixture']])
  } finally {
    app.unmount()
    store.handleUnauthorized()
  }
})

test('an open JobCard warms two idle filters, keeps hover prefetch, and cancels speculation when closed or hidden', async () => {
  const pinia = createPinia()
  const store = useAppStore(pinia)
  store.authenticated = true
  const job = { ...makeJob(43, 'running', {}), total_items: 600 }
  store.jobs = [job]
  const active = ref(true)
  let idle: (() => void) | undefined
  vi.stubGlobal('window', {
    requestIdleCallback: (cb: () => void) => { idle = cb; return 1 },
    cancelIdleCallback: () => { idle = undefined },
  })
  const signals: AbortSignal[] = []
  const getJob = vi.spyOn(api, 'getJob').mockImplementation(async (_id, query, signal) => {
    if (signal) {
      signals.push(signal)
      await new Promise((_, reject) => signal.addEventListener('abort', () => reject(signal.reason), { once: true }))
    }
    return {
      job, items: [makeJobItem(1, 43)], paginated: true, page: 1, page_size: 50,
      status: query?.status || 'all', status_counts: { failed: 5, downloading: 5, uploading: 3, done: 587 },
      total: 600, total_all: 600,
    }
  })
  let bindings!: Record<string, unknown>
  const view = setupOnly(JobCard, value => { bindings = value })
  const app = createTestApp(keptAlive(defineComponent({ render: () => h(view, { job, defaultExpanded: true }) }), active)).use(pinia)
  app.mount(node())
  try {
    await vi.waitFor(() => assert.ok(idle))
    assert.deepEqual(getJob.mock.calls.map(([, query]) => query?.status), ['all'])
    idle?.()
    assert.deepEqual(getJob.mock.calls.map(([, query]) => query?.status), ['all', 'failed', 'uploading'])
    ;(bindings.prefetchFilterPill as (status: string) => void)('downloading')
    assert.equal(getJob.mock.calls.at(-1)?.[1]?.status, 'downloading')
    await (bindings.toggleExpand as () => Promise<void>)()
    assert.equal(signals.length, 3)
    assert.ok(signals.every(signal => signal.aborted))

    await (bindings.toggleExpand as () => Promise<void>)()
    assert.ok(idle)
    idle?.()
    const newSignals = signals.slice(3)
    assert.equal(newSignals.length, 2)
    active.value = false
    await nextTick()
    assert.ok(newSignals.every(signal => signal.aborted))
  } finally {
    app.unmount()
    store.handleUnauthorized()
  }
})

test('history initializes its single list branch synchronously and keeps selection when the viewport changes', async () => {
  const pinia = createPinia()
  const store = useAppStore(pinia)
  store.authenticated = true
  const active = ref(true)
  const media = Object.assign(new EventTarget(), { matches: true })
  const listen = vi.spyOn(media, 'addEventListener')
  const unlisten = vi.spyOn(media, 'removeEventListener')
  const matchMedia = vi.fn(() => media)
  vi.stubGlobal('window', { matchMedia })
  vi.spyOn(api, 'listVideos').mockResolvedValue({
    items: [], total: 0, page: 1, page_size: 30,
    stats: { total: 0, uploaded: 0, downloaded: 0, baseline: 0, published_7d: 0, baseline_missing_metadata: 0 },
    facets: { sites: [], uploaders: [], uploader_labels: {}, qualities: [] },
  })
  const router = createRouter({ history: createMemoryHistory(), routes: [{ path: '/history', name: 'history', component: HistoryView }] })
  await router.push('/history')
  let desktop!: Ref<boolean>
  let selection!: Ref<Set<string>>
  const view = setupOnly(HistoryView, bindings => {
    desktop = bindings.isDesktop as typeof desktop
    selection = bindings.selectedViewkeys as typeof selection
    assert.equal(desktop.value, true)
  })
  const app = createTestApp(keptAlive(view, active)).use(pinia).use(router)
  app.mount(node())
  try {
    await nextTick()
    assert.deepEqual(matchMedia.mock.calls, [['(min-width: 768px)']])
    assert.equal(listen.mock.calls.length, 1)
    selection.value.add('selected-clip')
    media.matches = false
    media.dispatchEvent(new Event('change'))
    assert.equal(desktop.value, false)
    assert.deepEqual([...selection.value], ['selected-clip'])
    const source = readFileSync(new URL('../src/views/HistoryView.vue', import.meta.url), 'utf8')
    assert.match(source, /<div v-if="!isDesktop">[\s\S]*<div v-else class="overflow-x-auto">/)
    active.value = false
    await nextTick()
    assert.equal(unlisten.mock.calls.length, 1)
    media.matches = true
    media.dispatchEvent(new Event('change'))
    assert.equal(desktop.value, false)
    active.value = true
    await nextTick()
    assert.equal(desktop.value, true)
  } finally {
    app.unmount()
    store.handleUnauthorized()
  }
})

test('a hidden KeepAlive logs view keeps its rendered snapshot and catches up and scrolls on activation', async () => {
  const pinia = createPinia()
  const store = useAppStore(pinia)
  const entry = (id: number): LogEntry => ({ id, level: 'INFO', job_id: null, ts: '', message: `log ${id}` })
  store.logs = [entry(1)]
  const active = ref(true)
  const box = { scrollTop: 0, scrollHeight: 100 }
  let rendered!: Ref<LogEntry[]>
  const view = setupOnly(LogsView, bindings => {
    ;(bindings.boxRef as Ref<typeof box>).value = box
    rendered = bindings.filtered as typeof rendered
  })
  const app = createTestApp(keptAlive(view, active)).use(pinia)
  app.mount(node())
  try {
    await nextTick()
    assert.deepEqual(rendered.value.map(entry => entry.id), [1])
    active.value = false
    await nextTick()
    store.logs = [entry(1), entry(2)]
    box.scrollTop = 0
    await nextTick()
    assert.deepEqual(rendered.value.map(entry => entry.id), [1])
    assert.equal(box.scrollTop, 0)
    active.value = true
    await nextTick()
    await nextTick()
    assert.deepEqual(rendered.value.map(entry => entry.id), [1, 2])
    assert.equal(box.scrollTop, box.scrollHeight)
  } finally {
    app.unmount()
  }
})

test('select virtualizes large option lists, centers the active item on open, and avoids closed-state SelectContent pre-mounting', async () => {
  const options = [
    { label: '全部上传者', value: '' },
    ...Array.from({ length: 1000 }, (_, i) => ({ label: `Uploader ${i + 1}`, value: `u_${i + 1}` })),
  ]
  const emitted: string[] = []
  let openRef!: Ref<boolean>
  let isVirtualized!: Ref<boolean>
  let renderedOptions!: Ref<Array<{ option: { label: string; encoded: string }; index: number }>>
  let selectedLabel!: Ref<string>
  let scrollTop!: Ref<number>
  let selectOption!: (encoded: string) => void

  const host = setupOnly(Select as unknown as Component, (bindings) => {
    openRef = bindings.open as typeof openRef
    isVirtualized = bindings.isVirtualized as typeof isVirtualized
    renderedOptions = bindings.renderedOptions as typeof renderedOptions
    selectedLabel = bindings.selectedLabel as typeof selectedLabel
    scrollTop = bindings.scrollTop as typeof scrollTop
    selectOption = bindings.selectOption as typeof selectOption
  })
  const app = createTestApp(
    defineComponent({
      setup: () => () =>
        h(host, {
          modelValue: 'u_500',
          options,
          'onUpdate:modelValue': (val: string) => emitted.push(`update:${val}`),
          onChange: (val: string) => emitted.push(`change:${val}`),
        }),
    })
  )
  app.mount(node())
  try {
    assert.equal(isVirtualized.value, true)
    assert.equal(selectedLabel.value, 'Uploader 500')
    assert.ok(renderedOptions.value.length <= 24)

    openRef.value = true
    await nextTick()
    assert.ok(scrollTop.value > 0)
    assert.ok(renderedOptions.value.length <= 24)
    assert.ok(renderedOptions.value.some((item) => item.option.encoded === 'u_500'))

    // Clicking the already-selected option closes without firing redundant updates.
    selectOption('u_500')
    assert.equal(openRef.value, false)
    assert.deepEqual(emitted, [])

    // Selecting a new option emits update:modelValue + change and closes immediately.
    openRef.value = true
    await nextTick()
    selectOption('u_750')
    assert.equal(openRef.value, false)
    assert.deepEqual(emitted, ['update:u_750', 'change:u_750'])

    const source = readFileSync(new URL('../src/components/ui/Select.vue', import.meta.url), 'utf8')
    assert.match(source, /PopoverContent/)
    assert.doesNotMatch(source, /SelectContent/)
  } finally {
    app.unmount()
  }
})

test('desktop paints the full initial targets page and above-the-fold jobs on frame 0 while compact mobile keeps 8-card slicing', async () => {
  const targets: TargetRecord[] = Array.from({ length: 24 }, (_, idx) => ({
    id: idx + 1,
    site: 'pornhub',
    username: `creator_${idx + 1}`,
    display_name: `Creator ${idx + 1}`,
    target_type: 'model',
    enabled: true,
    avatar_url: '',
    preferred_quality: '',
    last_checked_at: '',
    last_error: '',
    last_new_count: 0,
    today_new_count: 0,
    video_total_count: 10,
    video_saved_count: 10,
    video_baseline_count: 0,
    created_at: '2026-12-01T00:00:00Z',
  }))
  const jobs: JobRecord[] = Array.from({ length: 20 }, (_, idx) => makeJob(idx + 1, 'completed', {}))

  for (const compact of [false, true]) {
    vi.stubGlobal('requestAnimationFrame', () => 1)
    vi.stubGlobal('cancelAnimationFrame', () => {})
    vi.stubGlobal('window', {
      matchMedia: (query: string) => ({ matches: compact && query.includes('max-width: 767px') }),
      setTimeout,
      clearTimeout,
    })

    const pinia = createPinia()
    const store = useAppStore(pinia)
    store.authenticated = true
    store.hydratedFromCache = true
    store.setTargetsCache(targets)
    store.jobs = jobs
    store.jobsLoaded = true

    const targetsRouter = createRouter({
      history: createMemoryHistory(),
      routes: [{ path: '/targets', name: 'targets', component: TargetsView }],
    })
    await targetsRouter.push('/targets')
    let targetBindings!: Record<string, unknown>
    const targetsApp = createTestApp(setupOnly(TargetsView, (b) => { targetBindings = b }))
      .use(pinia)
      .use(targetsRouter)
    targetsApp.mount(node())

    const jobsRouter = createRouter({
      history: createMemoryHistory(),
      routes: [{ path: '/jobs', name: 'jobs', component: JobsView }],
    })
    await jobsRouter.push('/jobs')
    let jobBindings!: Record<string, unknown>
    const jobsApp = createTestApp(setupOnly(JobsView, (b) => { jobBindings = b }))
      .use(pinia)
      .use(jobsRouter)
    jobsApp.mount(node())

    try {
      const renderedTargets = targetBindings.renderedTargets as Ref<TargetRecord[]>
      const isDeferredTargetCard = targetBindings.isDeferredTargetCard as (idx: number) => boolean
      const renderedJobs = jobBindings.renderedJobs as Ref<JobRecord[]>

      assert.equal(renderedTargets.value.length, compact ? 8 : 24)
      assert.equal(isDeferredTargetCard(11), compact)
      assert.equal(isDeferredTargetCard(23), compact)
      assert.equal(isDeferredTargetCard(24), true)
      assert.equal(renderedJobs.value.length, compact ? 8 : 20)
    } finally {
      targetsApp.unmount()
      jobsApp.unmount()
      store.handleUnauthorized()
    }
  }
})

test('quick-fill targets split into two interleaved rows above 4 items and deprioritize off-screen avatars', async () => {
  const makeTarget = (idx: number): TargetRecord => ({
    id: idx + 1,
    site: 'pornhub',
    username: `creator_${idx + 1}`,
    display_name: `Creator ${idx + 1}`,
    target_type: 'model',
    enabled: true,
    avatar_url: `https://example.test/a/${idx + 1}.jpg`,
    preferred_quality: '',
    last_checked_at: '',
    last_error: '',
    last_new_count: 0,
    today_new_count: 0,
    video_total_count: 5,
    video_saved_count: 5,
    video_baseline_count: 0,
    created_at: '2026-12-01T00:00:00Z',
  })

  const pinia = createPinia()
  const store = useAppStore(pinia)
  store.authenticated = true
  store.hydratedFromCache = true
  store.setTargetsCache(Array.from({ length: 4 }, (_, i) => makeTarget(i)))

  const router = createRouter({
    history: createMemoryHistory(),
    routes: [{ path: '/', name: 'downloads', component: DownloadView }],
  })
  await router.push('/')
  let bindings!: Record<string, unknown>
  const app = createTestApp(setupOnly(DownloadView, (b) => { bindings = b }))
    .use(pinia)
    .use(router)
  app.mount(node())

  try {
    const rows = bindings.quickTargetRows as Ref<TargetRecord[][]>
    assert.equal(rows.value.length, 1)
    assert.equal(rows.value[0].length, 4)

    store.setTargetsCache(Array.from({ length: 7 }, (_, i) => makeTarget(i)))
    await nextTick()
    assert.equal(rows.value.length, 2)
    assert.deepEqual(rows.value[0].map((t) => t.id), [1, 3, 5, 7])
    assert.deepEqual(rows.value[1].map((t) => t.id), [2, 4, 6])

    const source = readFileSync(new URL('../src/views/DownloadView.vue', import.meta.url), 'utf8')
    assert.match(source, /:loading="colIdx < QUICK_EAGER_COLS \? 'eager' : 'lazy'"/)
    assert.match(source, /:fetchpriority="colIdx < QUICK_EAGER_COLS \? undefined : 'low'"/)
  } finally {
    app.unmount()
    store.handleUnauthorized()
  }
})

test('non-default history pages hydrate cached page items immediately and never flash empty before first load', async () => {
  const sampleVideo: VideoRecord = {
    viewkey: 'ph_page2_clip',
    site: 'pornhub',
    title: 'Sample Page Two Video',
    uploader: 'creator_a',
    uploader_display_name: 'Creator A',
    target_type: 'model',
    quality: '1080p',
    status: 'uploaded',
    file_size: 123456,
    duration_seconds: 300,
    published_at: '2026-01-01',
    created_at: '2026-12-13T10:00:00Z',
    downloaded_at: '2026-12-13T10:00:00Z',
    uploaded_at: '2026-12-13T10:00:00Z',
    upload_requested: 1,
    video_page_url: 'https://www.pornhub.com/view_video.php?viewkey=ph_page2_clip',
    local_path: '/tmp/secret.mp4',
    remote_path: 'drive:/secret.mp4',
  }

  // Case 1: uncached /history?page=2 must report loadingHistory=true until first fetch resolves (no empty-state flash)
  const piniaUncached = createPinia()
  const storeUncached = useAppStore(piniaUncached)
  storeUncached.authenticated = true
  let resolveFetch!: (value: VideoListResponse) => void
  const listSpy = vi.spyOn(api, 'listVideos').mockImplementation(
    () => new Promise<VideoListResponse>((resolve) => { resolveFetch = resolve })
  )
  const routerUncached = createRouter({
    history: createMemoryHistory(),
    routes: [{ path: '/history', name: 'history', component: HistoryView }],
  })
  await routerUncached.push('/history?page=2')
  let uncachedBindings!: Record<string, unknown>
  const appUncached = createTestApp(keptAlive(setupOnly(HistoryView, (b) => { uncachedBindings = b }), ref(true)))
    .use(piniaUncached)
    .use(routerUncached)
  appUncached.mount(node())
  try {
    assert.equal((uncachedBindings.loadingHistory as Ref<boolean>).value, true)
    assert.equal((uncachedBindings.items as Ref<VideoRecord[]>).value.length, 0)
    resolveFetch({
      items: [sampleVideo],
      total: 65,
      page: 2,
      page_size: storeUncached.historyPageSize,
      stats: { total: 65, uploaded: 65, downloaded: 0, baseline: 0, published_7d: 0, baseline_missing_metadata: 0 },
      facets: { sites: ['pornhub'], uploaders: ['creator_a'], uploader_labels: { creator_a: 'Creator A' }, qualities: ['1080p'] },
    })
    await Promise.resolve()
    await nextTick()
    assert.equal((uncachedBindings.loadingHistory as Ref<boolean>).value, false)
    assert.equal((uncachedBindings.items as Ref<VideoRecord[]>).value.length, 1)
    assert.equal(storeUncached.historyViewCache?.page, 2)
    assert.equal(storeUncached.historyViewCache?.total, 65)
  } finally {
    appUncached.unmount()
    storeUncached.handleUnauthorized()
  }

  // Case 2: cached historyViewCache hydrates page 2 synchronously on mount without empty or loading flash
  const piniaCached = createPinia()
  const storeCached = useAppStore(piniaCached)
  storeCached.authenticated = true
  storeCached.hydratedFromCache = true
  const page2Key = buildHistoryQueryKey({
    site: '',
    search: '',
    uploader: '',
    status: '',
    quality: '',
    time_range: '',
    sort_by: 'activity',
    page: 2,
    page_size: storeCached.historyPageSize,
  })
  storeCached.setHistoryViewCache({
    key: page2Key,
    page: 2,
    total: 65,
    page_size: storeCached.historyPageSize,
    items: [sampleVideo],
  })
  listSpy.mockResolvedValue({
    items: [sampleVideo],
    total: 65,
    page: 2,
    page_size: storeCached.historyPageSize,
    stats: { total: 65, uploaded: 65, downloaded: 0, baseline: 0, published_7d: 0, baseline_missing_metadata: 0 },
    facets: { sites: ['pornhub'], uploaders: ['creator_a'], uploader_labels: { creator_a: 'Creator A' }, qualities: ['1080p'] },
  })
  const routerCached = createRouter({
    history: createMemoryHistory(),
    routes: [{ path: '/history', name: 'history', component: HistoryView }],
  })
  await routerCached.push('/history?page=2')
  let cachedBindings!: Record<string, unknown>
  const appCached = createTestApp(keptAlive(setupOnly(HistoryView, (b) => { cachedBindings = b }), ref(true)))
    .use(piniaCached)
    .use(routerCached)
  appCached.mount(node())
  try {
    assert.equal((cachedBindings.loadingHistory as Ref<boolean>).value, false)
    assert.equal((cachedBindings.items as Ref<VideoRecord[]>).value.length, 1)
    assert.equal((cachedBindings.total as Ref<number>).value, 65)
  } finally {
    appCached.unmount()
    storeCached.handleUnauthorized()
  }
})

test('router afterEach skips forcing scrollTo(0) on initial load so warm reload scroll restoration stays intact', () => {
  const routerSource = readFileSync(new URL('../src/router/index.ts', import.meta.url), 'utf8')
  assert.match(routerSource, /if \(typeof window === 'undefined' \|\| !from\.name \|\| !to\.name \|\| to\.name === from\.name\) return/)
  const mainSource = readFileSync(new URL('../src/main.ts', import.meta.url), 'utf8')
  assert.match(mainSource, /app\.mount\('#app'\)\s*await nextTick\(\)\s*restoreWarmReloadScroll\(\)/)
  const viteSource = readFileSync(new URL('../vite.config.ts', import.meta.url), 'utf8')
  assert.match(viteSource, /await \(window\.__PHDL_BOOT__&&window\.__PHDL_BOOT__/)
})

test('Button re-renders dynamic v-for and reactive slot counts when parent data or site changes', async () => {
  interface TestNode {
    type: string
    text: string
    parent: TestNode | null
    children: TestNode[]
  }
  const textOf = (el: TestNode): string => el.type === '#text' ? el.text : el.children.map(textOf).join('')
  const domRenderer = createRenderer<TestNode, TestNode>({
    patchProp() {},
    insert(child, parent, anchor) {
      if (child.parent) {
        const oldIdx = child.parent.children.indexOf(child)
        if (oldIdx >= 0) child.parent.children.splice(oldIdx, 1)
      }
      child.parent = parent
      const idx = anchor ? parent.children.indexOf(anchor) : -1
      if (idx >= 0) parent.children.splice(idx, 0, child)
      else parent.children.push(child)
    },
    remove(child) {
      if (!child.parent) return
      const idx = child.parent.children.indexOf(child)
      if (idx >= 0) child.parent.children.splice(idx, 1)
      child.parent = null
    },
    createElement(type) { return { type, text: '', parent: null, children: [] } },
    createText(text) { return { type: '#text', text, parent: null, children: [] } },
    createComment() { return { type: '#comment', text: '', parent: null, children: [] } },
    setText(el, text) { el.text = text },
    setElementText(el, text) {
      el.children = [{ type: '#text', text, parent: el, children: [] }]
    },
    parentNode(el) { return el.parent },
    nextSibling(el) {
      if (!el.parent) return null
      const idx = el.parent.children.indexOf(el)
      return idx >= 0 && idx + 1 < el.parent.children.length ? el.parent.children[idx + 1] : null
    },
  })

  const buttonPath = new URL('../src/components/ui/Button.vue', import.meta.url)
  const { descriptor } = parseSfc(readFileSync(buttonPath, 'utf8'), { filename: 'Button.vue' })
  const scriptCompiled = compileScript(descriptor, { id: 'button-test' })
  const compiled = compileTemplate({
    id: 'button-test',
    filename: 'Button.vue',
    source: descriptor.template?.content || '',
    compilerOptions: {
      mode: 'function',
      prefixIdentifiers: true,
      bindingMetadata: scriptCompiled.bindings,
    },
  })
  const clientRender = new Function('Vue', compiled.code)(Vue) as ComponentOptions['render']
  const ClientButton: Component = {
    ...(Button as ComponentOptions),
    render: clientRender,
  }

  const pills = ref([
    { value: 'all', label: '全部', count: 0 },
    { value: 'untracked', label: '未追更', count: 0 },
    { value: 'tracked', label: '已追更', count: 0 },
  ])
  const standaloneCount = ref(0)
  const Host = defineComponent({
    setup() {
      return () => h('div', [
        ...pills.value.map((pill) =>
          h(ClientButton, { key: pill.value, variant: 'outline', size: 'xs' }, {
            default: () => [
              h('span', pill.label),
              h('span', { class: 'font-mono text-[10px]' }, String(pill.count)),
            ],
          }),
        ),
        h(ClientButton, { variant: 'outline', size: 'sm' }, {
          default: () => `补全 ${standaloneCount.value}`,
        }),
      ])
    },
  })

  const root: TestNode = { type: 'root', text: '', parent: null, children: [] }
  const app = domRenderer.createApp(Host)
  app.provide(ssrContextKey, { modules: new Set() })
  app.mount(root)
  try {
    assert.equal(textOf(root), '全部0未追更0已追更0补全 0')

    pills.value = [
      { value: 'all', label: '全部', count: 224 },
      { value: 'untracked', label: '未追更', count: 4 },
      { value: 'tracked', label: '已追更', count: 220 },
    ]
    standaloneCount.value = 10
    await nextTick()
    assert.equal(textOf(root), '全部224未追更4已追更220补全 10')

    pills.value = [
      { value: 'all', label: '全部', count: 18 },
      { value: 'untracked', label: '未追更', count: 2 },
      { value: 'tracked', label: '已追更', count: 16 },
    ]
    await nextTick()
    assert.equal(textOf(root), '全部18未追更2已追更16补全 10')
  } finally {
    app.unmount()
  }
})

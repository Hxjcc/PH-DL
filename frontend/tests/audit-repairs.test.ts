import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { afterEach, test, vi } from 'vitest'
import { createPinia } from 'pinia'
import { createRenderer, defineComponent, h, KeepAlive, nextTick, ref, ssrContextKey, type Component, type ComponentOptions, type Ref } from 'vue'
import { createMemoryHistory, createRouter } from 'vue-router'
import { api } from '../src/api/client'
import VideoPlaybackDialog from '../src/components/VideoPlaybackDialog.vue'
import { useCloseOnExternalScroll } from '../src/composables/useCloseOnExternalScroll'
import { useAppStore } from '../src/stores/app'
import { SESSION_CACHE_KEY } from '../src/stores/sessionCache'
import type { VideoListResponse, VideoRecord } from '../src/types/api'
import DownloadView from '../src/views/DownloadView.vue'
import HistoryView from '../src/views/HistoryView.vue'
import TargetsView from '../src/views/TargetsView.vue'

interface PlayerFixture {
  options: { url: string }
  video: { currentTime: number; paused: boolean }
  fire: (name: string) => void
}
const players = vi.hoisted(() => [] as PlayerFixture[])

vi.mock('artplayer', () => {
  class TestPlayer {
    private events = new Map<string, (() => void)[]>()
    video = {
      currentTime: 0, duration: 120, paused: true, muted: false, volume: 0.8, playbackRate: 1,
      pause() {}, removeAttribute() {}, load() {},
    }
    constructor(public options: { url: string }) { players.push(this) }
    on(name: string, handler: () => void) { this.events.set(name, [...(this.events.get(name) ?? []), handler]) }
    once(name: string, handler: () => void) { this.on(name, handler) }
    fire(name: string) { for (const handler of this.events.get(name) ?? []) handler() }
    async play() { this.video.paused = false }
    destroy() {}
  }
  return { default: TestPlayer }
})

afterEach(() => {
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
  vi.useRealTimers()
  players.length = 0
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

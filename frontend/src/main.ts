import { createApp, nextTick } from 'vue'
import { createPinia } from 'pinia'
import App from './App.vue'
import { createAppRouter, hasHistoryFilters, prefetchWorkspaceViews, type PreloadedRoute } from './router'
import { useAppStore } from './stores/app'
import { setUnauthorizedHandler } from './api/client'
import { useAuthTransition } from './composables/useAuthTransition'
import { isNewBrowserEntry, markBrowserEntry } from './utils/browserEntry'
import { waitForCalmFrames } from './utils/afterPaint'
import './style.css'

declare global {
  interface Window {
    __PHDL_MANUAL_BOOT__?: number
    __PHDL_BOOT__?: (preloadedRoute?: PreloadedRoute) => Promise<void> | void
    __PHDL_BOOT_FAILED__?: () => void
  }
}

const RELOAD_SCROLL_KEY = 'phdl-reload-scroll-v1'
const RELOAD_SCROLL_TTL_MS = 15_000
let reloadScrollListenerAttached = false
let cancelReloadScroll: (() => void) | undefined

function currentScrollRouteUrl(): string {
  return `${window.location.pathname || '/'}${window.location.search || ''}`
}

function isReloadNavigation(): boolean {
  try {
    const entry = performance.getEntriesByType?.('navigation')?.[0] as PerformanceNavigationTiming | undefined
    return entry?.type === 'reload'
  } catch {
    return false
  }
}

function saveReloadScrollPosition() {
  if (typeof window === 'undefined') return
  try {
    const y = Math.round(window.scrollY || 0)
    if (y > 0) {
      window.sessionStorage.setItem(
        RELOAD_SCROLL_KEY,
        JSON.stringify({ url: currentScrollRouteUrl(), y, ts: Date.now() }),
      )
    } else {
      window.sessionStorage.removeItem(RELOAD_SCROLL_KEY)
    }
  } catch {}
}

function attachReloadScrollListener() {
  if (reloadScrollListenerAttached || typeof window === 'undefined') return
  reloadScrollListenerAttached = true
  window.addEventListener('pagehide', saveReloadScrollPosition)
}

export function restoreWarmReloadScroll() {
  if (typeof window === 'undefined') return
  let raw: string | null = null
  try {
    raw = window.sessionStorage.getItem(RELOAD_SCROLL_KEY)
    window.sessionStorage.removeItem(RELOAD_SCROLL_KEY)
  } catch {
    return
  }
  if (!raw || !isReloadNavigation()) return
  try {
    const parsed = JSON.parse(raw) as { url?: unknown; y?: unknown; ts?: unknown } | null
    const y = Number(parsed?.y)
    const ts = Number(parsed?.ts)
    if (
      parsed?.url === currentScrollRouteUrl() &&
      Number.isFinite(y) &&
      y > 0 &&
      Number.isFinite(ts) &&
      Date.now() - ts <= RELOAD_SCROLL_TTL_MS
    ) {
      window.scrollTo({ top: y, behavior: 'instant' as ScrollBehavior })
      if (window.scrollY >= y - 1 || typeof ResizeObserver === 'undefined') return
      const root = document.getElementById('app')
      if (!root) return
      // Wait for the deferred rows, never fight navigation or a user scroll.
      const initialTop = window.scrollY
      const controller = new AbortController()
      const observer = new ResizeObserver(() => {
        if (controller.signal.aborted || document.documentElement.scrollHeight - window.innerHeight < y - 1) return
        cancel()
        if (currentScrollRouteUrl() === parsed.url && Math.abs(window.scrollY - initialTop) <= 1) {
          window.scrollTo({ top: y, behavior: 'instant' as ScrollBehavior })
        }
      })
      const cancel = () => {
        controller.abort()
        observer.disconnect()
        clearTimeout(timeout)
        cancelReloadScroll = undefined
      }
      const timeout = setTimeout(cancel, 1500)
      cancelReloadScroll = cancel
      for (const event of ['wheel', 'touchstart', 'pointerdown', 'keydown', 'pagehide']) {
        window.addEventListener(event, cancel, { passive: true, signal: controller.signal })
      }
      window.addEventListener('scroll', () => {
        if (Math.abs(window.scrollY - initialTop) > 1) cancel()
      }, { passive: true, signal: controller.signal })
      observer.observe(root)
    }
  } catch {}
}

// Skip downloading heavy CJK variable webfonts on coarse-pointer mobile devices where native
// PingFang SC / Android system CJK fonts are already crisp and zero-latency.
const preferNativeSystemFonts =
  typeof window !== 'undefined' &&
  Boolean(window.matchMedia?.('(pointer: coarse)')?.matches)

let webFontsPromise: Promise<void> | null = null

function loadWebFonts(): Promise<void> {
  if (preferNativeSystemFonts || document.getElementById('app-fonts-stylesheet')) {
    return Promise.resolve()
  }
  if (!webFontsPromise) {
    webFontsPromise = import('./fonts').then(
      () => {},
      () => {},
    )
  }
  return webFontsPromise
}

function waitForFontsStylesheet(): Promise<void> {
  const link = document.getElementById('app-fonts-stylesheet') as HTMLLinkElement | null
  if (!link) return Promise.resolve()
  return waitForSingleStylesheet(link)
}

function waitForNextFrame(): Promise<void> {
  if (typeof requestAnimationFrame !== 'function') return Promise.resolve()
  return new Promise((resolve) => requestAnimationFrame(() => resolve()))
}

async function waitForBootFonts(maxWaitMs = 900): Promise<void> {
  if (preferNativeSystemFonts || typeof document === 'undefined' || !('fonts' in document)) return
  let timer: ReturnType<typeof setTimeout> | null = null
  try {
    await Promise.race([
      (async () => {
        await loadWebFonts()
        await waitForFontsStylesheet()
        // Wait two rAF ticks so the browser commits style/layout for the mounted #app
        // with fonts.css active and queues every visible unicode-range slice before fonts.ready.
        await waitForNextFrame()
        await waitForNextFrame()
        await document.fonts.ready
      })(),
      new Promise<void>((resolve) => {
        timer = setTimeout(resolve, maxWaitMs)
      }),
    ])
  } catch {
    // Never block boot splash dismissal if font loading fails.
  } finally {
    if (timer !== null) clearTimeout(timer)
  }
}

function waitForSingleStylesheet(link: HTMLLinkElement): Promise<void> {
  if (link.dataset.loaded === '1' || ((link.media === '' || link.media === 'all') && Boolean(link.sheet))) {
    if (link.media === 'print') link.media = 'all'
    return Promise.resolve()
  }
  return new Promise((resolve) => {
    let done = false
    const finish = () => {
      if (done) return
      done = true
      clearTimeout(timer)
      if (link.media === 'print') link.media = 'all'
      link.removeEventListener('load', finish)
      link.removeEventListener('error', finish)
      resolve()
    }
    const timer = setTimeout(finish, 4000)
    link.addEventListener('load', finish, { once: true })
    link.addEventListener('error', finish, { once: true })
  })
}

function waitForAppStylesheet(): Promise<void> {
  const links = Array.from(document.querySelectorAll<HTMLLinkElement>('link[data-app-stylesheet]'))
  if (links.length === 0) return Promise.resolve()
  return Promise.all(links.map(waitForSingleStylesheet)).then(() => {})
}

function waitForMountTarget(): Promise<void> {
  if (document.getElementById('app') || document.readyState !== 'loading') return Promise.resolve()
  return new Promise((resolve) => {
    document.addEventListener('DOMContentLoaded', () => resolve(), { once: true })
  })
}

function dismissBootSplash(animate: boolean, onDone?: () => void) {
  const el = document.getElementById('boot-splash')
  if (!el) {
    document.documentElement.classList.remove('boot-splash-active')
    onDone?.()
    return
  }
  const reduced = Boolean(window.matchMedia?.('(prefers-reduced-motion: reduce)')?.matches)
  if (!animate || reduced) {
    el.remove()
    document.documentElement.classList.remove('boot-splash-active')
    onDone?.()
    return
  }
  el.classList.add('boot-splash-reveal')
  const finishTarget = el.querySelector<HTMLElement>('.boot-splash-mist') || el
  let done = false
  let timer: ReturnType<typeof setTimeout> | null = null
  const onAnimationEnd = (event: AnimationEvent) => {
    if (event.target !== finishTarget) return
    if (event.animationName === 'boot-mist-fade' || event.animationName === 'boot-mist-expand') {
      cleanup()
    }
  }
  const cleanup = () => {
    if (done) return
    done = true
    finishTarget.removeEventListener('animationend', onAnimationEnd)
    if (timer !== null) {
      clearTimeout(timer)
      timer = null
    }
    el.remove()
    document.documentElement.classList.remove('boot-splash-active')
    onDone?.()
  }
  // Avoid calling getAnimations() right after class toggle: it forces a synchronous style flush
  // on frame 0 of the reveal. Listen to animationend with a safety timer instead.
  finishTarget.addEventListener('animationend', onAnimationEnd)
  timer = setTimeout(cleanup, 780)
}

let booted = false

export function boot(preloadedRoute?: PreloadedRoute): Promise<void> {
  if (booted) return Promise.resolve()
  booted = true
  attachReloadScrollListener()

  const app = createApp(App)
  const pinia = createPinia()
  const router = createAppRouter(preloadedRoute)
  router.beforeEach(() => { cancelReloadScroll?.() })
  app.use(pinia)
  app.use(router)

  const store = useAppStore(pinia)
  const { runAuthTransition } = useAuthTransition()
  setUnauthorizedHandler(() => {
    store.handleUnauthorized()
    if (router.currentRoute.value.name !== 'login') {
      router.push({ name: 'login' })
    }
  })

  // The head only validates the envelope. Fall back to a cold start if the payload was malformed.
  const currentPath = window.location.pathname || '/'
  const isLoginPath = currentPath === '/login' || currentPath.startsWith('/login/')
  if (window.__PHDL_MANUAL_BOOT__ && !store.hydratedFromCache && !isLoginPath) {
    document.documentElement.classList.add('boot-splash-active')
  }
  const hasBootSplash = document.documentElement.classList.contains('boot-splash-active')

  function warmExtraFontScripts() {
    if (preferNativeSystemFonts || typeof document === 'undefined' || !('fonts' in document)) return
    // Preload non-ASCII Inter Variable subsets and common CJK UI slices during idle
    // so switching to /history or /jobs never triggers a font swap on titles or table headers.
    void waitForFontsStylesheet()
      .then(() =>
        Promise.allSettled([
          document.fonts.load('400 14px "Inter Variable"', 'A\u0100\u0410\u0460\u03A9\u1EBF'),
          document.fonts.load('500 14px "Noto Sans SC Variable"', '视频标题上传者画质大小状态记录时间操作历史筛选暂匹补'),
        ]),
      )
      .catch(() => {})
  }

  function scheduleDeferredWarmup(includeRealtimeAndData = false, filteredHistory = false) {
    if (includeRealtimeAndData && store.authenticated) {
      store.startRealtime()
    }
    const run = () => {
      void loadWebFonts().then(warmExtraFontScripts)
      if (store.authenticated) {
        if (includeRealtimeAndData) {
          store.prefetchAll(filteredHistory)
        }
        prefetchWorkspaceViews()
      }
    }
    if (typeof window.requestIdleCallback === 'function') {
      window.requestIdleCallback(run, { timeout: 1200 })
    } else {
      setTimeout(run, 180)
    }
  }

  function markAuthenticatedEntry() {
    if (!store.authenticated || router.currentRoute.value.meta.public) return
    const first = isNewBrowserEntry()
    markBrowserEntry()
    if (first) void runAuthTransition('entry')
  }

  if (hasBootSplash) {
    return (async () => {
      let filteredHistory = false
      try {
        await Promise.all([
          router.isReady(),
          waitForAppStylesheet(),
          waitForMountTarget(),
          !preferNativeSystemFonts ? loadWebFonts() : Promise.resolve(),
        ])
        const route = router.currentRoute.value
        filteredHistory = hasHistoryFilters(route)
        // The pre-paint #boot-splash already covered cold JS/CSS/auth bootstrap from 0ms,
        // so mount behind it and reveal once without flashing a second entry loader or font swap.
        if (store.authenticated && !route.meta.public) {
          markBrowserEntry()
        }
        app.mount('#app')
        await nextTick()
        await waitForBootFonts(900)
        await waitForCalmFrames({ requiredFrames: 2, minCalmMs: 80, maxFrameMs: 30, maxWaitMs: 360 })
        dismissBootSplash(true, () => scheduleDeferredWarmup(true, filteredHistory))
      } catch {
        if (window.__PHDL_BOOT_FAILED__) return window.__PHDL_BOOT_FAILED__()
        dismissBootSplash(false)
        app.mount('#app')
        scheduleDeferredWarmup(true, filteredHistory)
      }
    })()
  }

  // Warm F5 path: entry CSS, fonts.css, route CSS, and the matched route component are already
  // loaded under blocking="render". Awaiting this promise from the inline blocking="render" module
  // keeps Chromium Paint Holding active until #app is mounted and scrolled to its saved position.
  const finishWarmMount = async () => {
    dismissBootSplash(false)
    const route = router.currentRoute.value
    if (store.authenticated && !route.meta.public) {
      if (isNewBrowserEntry() && !store.authChecked) {
        void store.revalidateSession(route.name).then((ok) => {
          if (ok) markAuthenticatedEntry()
        })
      } else {
        markAuthenticatedEntry()
      }
    }
    app.mount('#app')
    await nextTick()
    restoreWarmReloadScroll()
    scheduleDeferredWarmup()
  }

  const ready = document.getElementById('app')
    ? router.isReady()
    : Promise.all([router.isReady(), waitForMountTarget()])

  return ready.then(finishWarmMount, () => {
    if (window.__PHDL_BOOT_FAILED__) return window.__PHDL_BOOT_FAILED__()
    dismissBootSplash(false)
    app.mount('#app')
    restoreWarmReloadScroll()
    scheduleDeferredWarmup()
  })
}

window.__PHDL_BOOT__ = boot

if (!window.__PHDL_MANUAL_BOOT__) {
  void boot().catch(error => {
    if (window.__PHDL_BOOT_FAILED__) window.__PHDL_BOOT_FAILED__()
    else throw error
  })
}

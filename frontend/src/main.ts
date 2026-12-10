import { createApp, nextTick } from 'vue'
import { createPinia } from 'pinia'
import App from './App.vue'
import { createAppRouter, hasHistoryFilters, prefetchWorkspaceViews, type PreloadedRoute } from './router'
import { useAppStore } from './stores/app'
import { setUnauthorizedHandler } from './api/client'
import { useAuthTransition } from './composables/useAuthTransition'
import { isNewBrowserEntry, markBrowserEntry } from './utils/browserEntry'
import './style.css'

declare global {
  interface Window {
    __PHDL_MANUAL_BOOT__?: number
    __PHDL_BOOT__?: (preloadedRoute?: PreloadedRoute) => void
  }
}

// On warm F5, smartBootAssets() already injected #app-fonts-stylesheet with blocking="render";
// on cold open (or dev server), kick off the async fonts chunk immediately in parallel.
const fontsPromise = document.getElementById('app-fonts-stylesheet')
  ? Promise.resolve()
  : import('./fonts').catch(() => {})

async function waitForRenderedFonts(maxWaitMs: number): Promise<void> {
  const deadline = Date.now() + maxWaitMs
  const raceWithDeadline = (promise: Promise<unknown>): Promise<void> => {
    const remaining = deadline - Date.now()
    if (remaining <= 0) return Promise.resolve()
    return new Promise((resolve) => {
      let done = false
      const finish = () => {
        if (done) return
        done = true
        clearTimeout(timer)
        resolve()
      }
      const timer = setTimeout(finish, remaining)
      promise.then(finish, finish)
    })
  }
  await raceWithDeadline(fontsPromise)
  if (typeof document !== 'undefined' && document.fonts?.ready) {
    // Force style/layout once mounted so Chromium schedules loads for rendered unicode-range subsets.
    void document.body?.offsetHeight
    await raceWithDeadline(document.fonts.ready)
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
  if (document.getElementById('app')) return Promise.resolve()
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
  const cleanup = () => {
    if (done) return
    done = true
    if (timer !== null) {
      clearTimeout(timer)
      timer = null
    }
    el.remove()
    document.documentElement.classList.remove('boot-splash-active')
    onDone?.()
  }
  const animations = typeof finishTarget.getAnimations === 'function' ? finishTarget.getAnimations() : []
  if (typeof finishTarget.getAnimations === 'function' && animations.length === 0) {
    cleanup()
    return
  }
  timer = setTimeout(cleanup, 920)
  if (animations.length > 0) {
    void Promise.allSettled(animations.map((anim) => anim.finished)).then(cleanup)
  } else {
    finishTarget.addEventListener('animationend', cleanup, { once: true })
  }
}

let booted = false

export function boot(preloadedRoute?: PreloadedRoute): void {
  if (booted) return
  booted = true

  const app = createApp(App)
  const pinia = createPinia()
  const router = createAppRouter(preloadedRoute)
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

  const hasBootSplash = document.documentElement.classList.contains('boot-splash-active')

  function scheduleDeferredWarmup(includeRealtimeAndData = false, filteredHistory = false) {
    if (includeRealtimeAndData && store.authenticated) {
      store.startRealtime()
    }
    const run = () => {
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
      setTimeout(run, 150)
    }
  }

  function markAuthenticatedEntry() {
    if (!store.authenticated || router.currentRoute.value.meta.public) return
    const first = isNewBrowserEntry()
    markBrowserEntry()
    if (first) void runAuthTransition('entry')
  }

  if (hasBootSplash) {
    void (async () => {
      let filteredHistory = false
      try {
        await Promise.all([router.isReady(), waitForAppStylesheet(), waitForMountTarget()])
        const route = router.currentRoute.value
        filteredHistory = hasHistoryFilters(route)
        // The pre-paint #boot-splash already covered cold JS/CSS/auth bootstrap from 0ms,
        // so mount behind it and reveal once without flashing a second entry loader.
        if (store.authenticated && !route.meta.public) {
          markBrowserEntry()
        }
        app.mount('#app')
        await nextTick()
        await waitForRenderedFonts(240)
        const startReveal = () => {
          dismissBootSplash(true, () => scheduleDeferredWarmup(true, filteredHistory))
        }
        if (typeof requestAnimationFrame === 'function') {
          // Let Chromium commit and rasterize #app for one full frame behind the opaque splash
          // before starting the GPU-composited radial dissolve.
          requestAnimationFrame(() => requestAnimationFrame(startReveal))
        } else {
          startReveal()
        }
      } catch {
        dismissBootSplash(false)
        app.mount('#app')
        scheduleDeferredWarmup(true, filteredHistory)
      }
    })()
    return
  }

  // Warm F5 path: entry CSS, fonts.css, route CSS, and the matched route component are already
  // loaded under blocking="render". Mount in the immediate microtask once router.isReady() resolves
  // so Chromium Paint Holding swaps old->new in one atomic frame without any blank flash.
  const finishWarmMount = () => {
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
    scheduleDeferredWarmup()
  }

  const ready = document.getElementById('app')
    ? router.isReady()
    : Promise.all([router.isReady(), waitForMountTarget()])

  void ready.then(finishWarmMount, () => {
    dismissBootSplash(false)
    app.mount('#app')
    scheduleDeferredWarmup()
  })
}

window.__PHDL_BOOT__ = boot

if (!window.__PHDL_MANUAL_BOOT__) {
  boot()
}

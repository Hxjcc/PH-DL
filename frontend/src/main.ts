import { createApp, nextTick } from 'vue'
import { createPinia } from 'pinia'
import App from './App.vue'
import router, { prefetchWorkspaceViews } from './router'
import { useAppStore } from './stores/app'
import { setUnauthorizedHandler } from './api/client'
import { useAuthTransition } from './composables/useAuthTransition'
import { isNewBrowserEntry, markBrowserEntry } from './utils/browserEntry'
import './style.css'

const app = createApp(App)
const pinia = createPinia()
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
// Start loading the async font stylesheet immediately so warm F5 reloads decode cached
// webfonts before the first visible paint (preventing post-paint FOUT layout jumps)
// without blocking the 0ms inline #boot-splash on cold opens.
const fontsPromise = import('./fonts').catch(() => {})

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

function waitForAppStylesheet(): Promise<void> {
  const link = document.getElementById('app-stylesheet') as HTMLLinkElement | null
  if (!link) return Promise.resolve()
  if (link.dataset.loaded === '1' || (link.media === 'all' && Boolean(link.sheet))) {
    link.media = 'all'
    return Promise.resolve()
  }
  return new Promise((resolve) => {
    let done = false
    const finish = () => {
      if (done) return
      done = true
      clearTimeout(timer)
      link.media = 'all'
      link.removeEventListener('load', finish)
      link.removeEventListener('error', finish)
      resolve()
    }
    const timer = setTimeout(finish, 4000)
    link.addEventListener('load', finish, { once: true })
    link.addEventListener('error', finish, { once: true })
  })
}

function dismissBootSplash(animate: boolean) {
  const el = document.getElementById('boot-splash')
  if (!el) {
    document.documentElement.classList.remove('boot-splash-active')
    return
  }
  const reduced = Boolean(window.matchMedia?.('(prefers-reduced-motion: reduce)')?.matches)
  if (!animate || reduced) {
    el.remove()
    document.documentElement.classList.remove('boot-splash-active')
    return
  }
  el.classList.add('boot-splash-reveal')
  let done = false
  const cleanup = () => {
    if (done) return
    done = true
    clearTimeout(timer)
    el.remove()
    document.documentElement.classList.remove('boot-splash-active')
  }
  const timer = setTimeout(cleanup, 420)
  el.addEventListener('animationend', cleanup, { once: true })
}

function scheduleDeferredWarmup() {
  const run = () => {
    if (store.authenticated) {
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

Promise.all([router.isReady(), waitForAppStylesheet()])
  .then(async () => {
    const route = router.currentRoute.value
    if (hasBootSplash) {
      // The pre-paint #boot-splash already covered cold JS/CSS/auth bootstrap from 0ms,
      // so mount behind it and reveal once without flashing a second entry loader.
      if (store.authenticated && !route.meta.public) {
        markBrowserEntry()
      }
      app.mount('#app')
      await nextTick()
      await waitForRenderedFonts(240)
      if (typeof requestAnimationFrame === 'function') {
        requestAnimationFrame(() => dismissBootSplash(true))
      } else {
        dismissBootSplash(true)
      }
    } else {
      dismissBootSplash(false)
      if (store.authenticated && !route.meta.public) {
        if (isNewBrowserEntry() && !store.authChecked) {
          void store.revalidateSession(route.name).then((ok) => {
            if (ok) markAuthenticatedEntry()
          })
        } else {
          markAuthenticatedEntry()
        }
      }
      const rootEl = document.getElementById('app')
      // Use non-inherited opacity on #app (never visibility:hidden, which inherits into
      // transition-all descendants like buttons/inputs/sidebar and causes a split-frame flash).
      if (rootEl) rootEl.style.opacity = '0'
      try {
        app.mount('#app')
        await nextTick()
        await waitForRenderedFonts(120)
      } finally {
        if (rootEl) rootEl.style.opacity = ''
      }
    }
    scheduleDeferredWarmup()
  })
  .catch(() => {
    dismissBootSplash(false)
    app.mount('#app')
    scheduleDeferredWarmup()
  })

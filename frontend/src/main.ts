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
    void import('./fonts').catch(() => {})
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
      app.mount('#app')
    }
    scheduleDeferredWarmup()
  })
  .catch(() => {
    dismissBootSplash(false)
    app.mount('#app')
    scheduleDeferredWarmup()
  })

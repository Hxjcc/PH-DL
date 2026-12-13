import { nextTick } from 'vue'
import {
  createRouter,
  createWebHistory,
  type RouteComponent,
  type RouteLocationNormalized,
  type RouteLocationRaw,
  type RouteRecordRaw,
} from 'vue-router'
import { useAppStore } from '../stores/app'
import { SESSION_LOGOUT_KEY } from '../stores/sessionCache'
import { isDefaultHistoryQuery, parseHistoryRouteQuery } from '../utils/historyRoute'

export interface PreloadedRoute {
  path: string
  component: RouteComponent
}

const loadedRoutePaths = new Set<string>()

function trackRouteLoader<T>(path: string, loader: () => Promise<T>): () => Promise<T> {
  let inflight: Promise<T> | null = null
  return () => {
    if (!inflight) {
      inflight = loader().then(
        (mod) => {
          loadedRoutePaths.add(path)
          return mod
        },
        (err) => {
          inflight = null
          throw err
        },
      )
    }
    return inflight
  }
}

const loadLoginView = trackRouteLoader('/login', () => import('../views/LoginView.vue'))
const loadDownloadView = trackRouteLoader('/', () => import('../views/DownloadView.vue'))
const loadJobsView = trackRouteLoader('/jobs', () => import('../views/JobsView.vue'))
const loadTargetsView = trackRouteLoader('/targets', () => import('../views/TargetsView.vue'))
const loadHistoryView = trackRouteLoader('/history', () => import('../views/HistoryView.vue'))
const loadLogsView = trackRouteLoader('/logs', () => import('../views/LogsView.vue'))
const loadSettingsView = trackRouteLoader('/settings', () => import('../views/SettingsView.vue'))

const workspaceViewLoaders = [
  loadDownloadView,
  loadJobsView,
  loadTargetsView,
  loadHistoryView,
  loadLogsView,
  loadSettingsView,
]

const routeLoadersByPath: Record<string, () => Promise<unknown>> = {
  '/': loadDownloadView,
  '/jobs': loadJobsView,
  '/targets': loadTargetsView,
  '/history': loadHistoryView,
  '/logs': loadLogsView,
  '/settings': loadSettingsView,
}

let workspaceViewsPrefetched = false

export function isRouteLoaded(path: string): boolean {
  return loadedRoutePaths.has(path)
}

export function preloadRouteByPath(path: string) {
  const loader = routeLoadersByPath[path]
  if (loader) void loader().catch(() => {})
}

export function prefetchWorkspaceViews() {
  if (workspaceViewsPrefetched) return
  workspaceViewsPrefetched = true
  let idx = 0
  const scheduleNext = () => {
    if (idx >= workspaceViewLoaders.length) return
    const loader = workspaceViewLoaders[idx++]
    void loader().catch(() => {})
    if (idx >= workspaceViewLoaders.length) return
    if (typeof window !== 'undefined' && typeof window.requestIdleCallback === 'function') {
      window.requestIdleCallback(scheduleNext, { timeout: 900 })
    } else {
      setTimeout(scheduleNext, 120)
    }
  }
  scheduleNext()
}

declare module 'vue-router' {
  interface RouteMeta {
    public?: boolean
  }
}

function preloadMatchedComponents(to: RouteLocationNormalized) {
  for (const record of to.matched) {
    const comp = record.components?.default
    if (typeof comp === 'function') {
      void (comp as () => Promise<unknown>)().catch(() => {})
    }
  }
}

export function hasHistoryFilters(route: RouteLocationNormalized) {
  return route.name === 'history' && !isDefaultHistoryQuery(parseHistoryRouteQuery(route.query))
}

async function resolveAsyncGuard(
  store: ReturnType<typeof useAppStore>,
  to: RouteLocationNormalized,
): Promise<true | RouteLocationRaw> {
  const filteredHistory = hasHistoryFilters(to)
  if (!store.authChecked) {
    const deferPrefetch =
      typeof document !== 'undefined' && document.documentElement.classList.contains('boot-splash-active')
    await store.checkAuth(to.meta.public ? null : to.name, filteredHistory, deferPrefetch)
  }
  if (!to.meta.public && !store.authenticated) {
    return { name: 'login', query: { next: to.fullPath } }
  }
  if (to.name === 'login' && store.authenticated) {
    return { name: 'download' }
  }
  if (!to.meta.public && store.authenticated) {
    await store.ensureRouteData(to.name, filteredHistory)
  }
  return true
}

export function createAppRouter(preloaded?: PreloadedRoute) {
  if (preloaded?.path) {
    loadedRoutePaths.add(preloaded.path)
  }
  const resolveComponent = (path: string, loader: () => Promise<{ default: RouteComponent }>) =>
    preloaded?.path === path ? preloaded.component : loader

  const routes: RouteRecordRaw[] = [
    { path: '/login', name: 'login', component: resolveComponent('/login', loadLoginView), meta: { public: true } },
    { path: '/', name: 'download', component: resolveComponent('/', loadDownloadView) },
    { path: '/jobs', name: 'jobs', component: resolveComponent('/jobs', loadJobsView) },
    { path: '/targets', name: 'targets', component: resolveComponent('/targets', loadTargetsView) },
    { path: '/history', name: 'history', component: resolveComponent('/history', loadHistoryView) },
    { path: '/logs', name: 'logs', component: resolveComponent('/logs', loadLogsView) },
    { path: '/settings', name: 'settings', component: resolveComponent('/settings', loadSettingsView) },
    { path: '/:pathMatch(.*)*', redirect: '/' },
  ]

  const router = createRouter({
    history: createWebHistory(),
    routes,
  })

  let watchingLogout = false
  const routeScrollPositions = new Map<string, number>()

  router.beforeEach((to, from) => {
    if (typeof window !== 'undefined' && from.name && from.name !== to.name) {
      routeScrollPositions.set(String(from.name), window.scrollY || 0)
    }
    preloadMatchedComponents(to)
    const store = useAppStore()
    if (!watchingLogout && typeof window !== 'undefined') {
      watchingLogout = true
      window.addEventListener('storage', (event) => {
        if (event.key !== SESSION_LOGOUT_KEY || !store.handleCrossTabLogout(Number(event.newValue))) return
        if (router.currentRoute.value.name !== 'login') void router.replace({ name: 'login' })
      })
    }
    // A same-tab reload can paint cached data or the route's loading state while auth is checked.
    if (store.hydratedFromCache && !store.authChecked && !to.meta.public) {
      void store.revalidateSession(to.name, hasHistoryFilters(to)).then((ok) => {
        const current = router.currentRoute.value
        if (!ok && current.name !== 'login') {
          return router.replace({ name: 'login', query: { next: current.name ? current.fullPath : to.fullPath } })
        }
        if (ok && current.name && current.name !== to.name && !current.meta.public) {
          return store.ensureRouteData(current.name, hasHistoryFilters(current))
        }
      }).catch(() => {
        // Route components can retry their data requests after an interrupted navigation.
      })
      return true
    }
    if (store.authChecked && !to.meta.public && store.authenticated) {
      if (!store.hasRouteCache(to.name)) {
        void store.ensureRouteData(to.name, hasHistoryFilters(to))
      }
      return true
    }
    return resolveAsyncGuard(store, to)
  })

  router.afterEach((to, from) => {
    if (typeof window === 'undefined' || !from.name || !to.name || to.name === from.name) return
    if (to.name === 'jobs' && to.query.job) return
    const savedTop = routeScrollPositions.get(String(to.name)) ?? 0
    void nextTick(() => {
      window.scrollTo({ top: savedTop, behavior: 'instant' as ScrollBehavior })
    })
  })

  return router
}

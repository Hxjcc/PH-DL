import { createRouter, createWebHistory, type RouteLocationNormalized, type RouteLocationRaw, type RouteRecordRaw } from 'vue-router'
import { useAppStore } from '../stores/app'
import { SESSION_LOGOUT_KEY } from '../stores/sessionCache'
import { isDefaultHistoryQuery, parseHistoryRouteQuery } from '../utils/historyRoute'

const loadLoginView = () => import('../views/LoginView.vue')
const loadDownloadView = () => import('../views/DownloadView.vue')
const loadJobsView = () => import('../views/JobsView.vue')
const loadTargetsView = () => import('../views/TargetsView.vue')
const loadHistoryView = () => import('../views/HistoryView.vue')
const loadLogsView = () => import('../views/LogsView.vue')
const loadSettingsView = () => import('../views/SettingsView.vue')

const workspaceViewLoaders = [
  loadDownloadView,
  loadJobsView,
  loadTargetsView,
  loadHistoryView,
  loadLogsView,
  loadSettingsView,
]

let workspaceViewsPrefetched = false

export function prefetchWorkspaceViews() {
  if (workspaceViewsPrefetched) return
  workspaceViewsPrefetched = true
  for (const loader of workspaceViewLoaders) {
    void loader().catch(() => {})
  }
}

declare module 'vue-router' {
  interface RouteMeta {
    public?: boolean
  }
}

const routes: RouteRecordRaw[] = [
  { path: '/login', name: 'login', component: loadLoginView, meta: { public: true } },
  { path: '/', name: 'download', component: loadDownloadView },
  { path: '/jobs', name: 'jobs', component: loadJobsView },
  { path: '/targets', name: 'targets', component: loadTargetsView },
  { path: '/history', name: 'history', component: loadHistoryView },
  { path: '/logs', name: 'logs', component: loadLogsView },
  { path: '/settings', name: 'settings', component: loadSettingsView },
  { path: '/:pathMatch(.*)*', redirect: '/' },
]

const router = createRouter({
  history: createWebHistory(),
  routes,
})

let watchingLogout = false

function preloadMatchedComponents(to: RouteLocationNormalized) {
  for (const record of to.matched) {
    const comp = record.components?.default
    if (typeof comp === 'function') {
      void (comp as () => Promise<unknown>)().catch(() => {})
    }
  }
}

function hasHistoryFilters(route: RouteLocationNormalized) {
  return route.name === 'history' && !isDefaultHistoryQuery(parseHistoryRouteQuery(route.query))
}

async function resolveAsyncGuard(
  store: ReturnType<typeof useAppStore>,
  to: RouteLocationNormalized,
): Promise<true | RouteLocationRaw> {
  const filteredHistory = hasHistoryFilters(to)
  if (!store.authChecked) {
    await store.checkAuth(to.meta.public ? null : to.name, filteredHistory)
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

router.beforeEach((to) => {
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
  if (store.authChecked && !to.meta.public && store.authenticated && store.hasRouteCache(to.name)) {
    return true
  }
  return resolveAsyncGuard(store, to)
})

export default router

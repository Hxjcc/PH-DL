<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { PopoverRoot, PopoverTrigger, PopoverPortal, PopoverContent } from 'reka-ui'
import {
  Download,
  ListChecks,
  RefreshCw,
  Database,
  Terminal,
  Settings,
  LogOut,
  HardDrive,
  PanelLeft,
  ChevronRight,
  UserRound,
} from 'lucide-vue-next'
import { isRouteLoaded, preloadRouteByPath } from '../router'
import { useAppStore } from '../stores/app'
import { useAuthTransition } from '../composables/useAuthTransition'
import { useCloseOnExternalScroll } from '../composables/useCloseOnExternalScroll'
import { formatBytes } from '../utils/format'
import { getErrorMessage } from '../utils/errors'
import { APP_VERSION_LABEL } from '../utils/version'
import BrandMark from '../components/BrandMark.vue'
import ThemeToggleButton from '../components/ThemeToggleButton.vue'
import Button from '../components/ui/Button.vue'
import Badge from '../components/ui/Badge.vue'
import Progress from '../components/ui/Progress.vue'

const route = useRoute()
const router = useRouter()
const store = useAppStore()
const { authTransition, runAuthTransition } = useAuthTransition()

const collapsed = ref(false)
const mobileAccountOpen = ref(false)
const headerAvatarBroken = ref(false)
const loggingOut = ref(false)
const pendingMobileNav = ref<string | null>(null)
let pendingNavResetTimer: ReturnType<typeof setTimeout> | null = null
const navRipples = ref<{ id: number; name: string; x: number; y: number; size: number }[]>([])
let nextNavRippleId = 0
useCloseOnExternalScroll(mobileAccountOpen, 16)

function clearPendingMobileNav() {
  pendingMobileNav.value = null
  if (pendingNavResetTimer !== null) {
    clearTimeout(pendingNavResetTimer)
    pendingNavResetTimer = null
  }
}

function handleMobileNavClick(name: string, path: string) {
  if (route.name === name) {
    clearPendingMobileNav()
    if (typeof window !== 'undefined' && window.scrollY > 16) {
      window.scrollTo({ top: 0, behavior: 'smooth' })
    }
    return
  }
  // Only paint optimistic pending highlight while the route chunk is still fetching;
  // warm switches resolve in the immediate microtask and skipping an extra DOM mutation
  // avoids a forced layout read inside vue-router's scroll-position capture.
  if (isRouteLoaded(path)) return
  pendingMobileNav.value = name
  if (pendingNavResetTimer !== null) clearTimeout(pendingNavResetTimer)
  pendingNavResetTimer = setTimeout(clearPendingMobileNav, 1500)
}

onBeforeUnmount(clearPendingMobileNav)

function handleNavPointerDown(name: string, event: PointerEvent) {
  if (event.button !== 0) return
  if (typeof window !== 'undefined' && window.matchMedia?.('(prefers-reduced-motion: reduce)').matches) return
  const el = event.currentTarget as HTMLElement | null
  if (!el) return
  const rect = el.getBoundingClientRect()
  const size = Math.max(rect.width, rect.height) * 1.4
  const x = event.clientX - rect.left
  const y = event.clientY - rect.top
  const id = ++nextNavRippleId
  navRipples.value = [...navRipples.value, { id, name, x, y, size }]
  setTimeout(() => {
    navRipples.value = navRipples.value.filter((r) => r.id !== id)
  }, 480)
}

watch(
  () => store.accountAvatarUrl,
  () => {
    headerAvatarBroken.value = false
  }
)

watch(
  () => route.fullPath,
  () => {
    mobileAccountOpen.value = false
    clearPendingMobileNav()
  }
)

const navGroups = [
  {
    label: '工作台',
    items: [
      { name: 'download', path: '/', label: '新建下载', icon: Download },
      { name: 'jobs', path: '/jobs', label: '任务队列', icon: ListChecks },
      { name: 'targets', path: '/targets', label: '自动追更', icon: RefreshCw },
      { name: 'history', path: '/history', label: '历史记录', icon: Database },
    ],
  },
  {
    label: '系统',
    items: [
      { name: 'logs', path: '/logs', label: '实时日志', icon: Terminal },
      { name: 'settings', path: '/settings', label: '系统设置', icon: Settings },
    ],
  },
]

const allNavItems = navGroups.flatMap((g) => g.items)
const mobileNavItems = [
  { name: 'download', path: '/', label: '下载', icon: Download },
  { name: 'jobs', path: '/jobs', label: '任务', icon: ListChecks },
  { name: 'targets', path: '/targets', label: '追更', icon: RefreshCw },
  { name: 'history', path: '/history', label: '历史', icon: Database },
  { name: 'logs', path: '/logs', label: '日志', icon: Terminal },
  { name: 'settings', path: '/settings', label: '设置', icon: Settings },
]
const activeMobileNav = computed(() => pendingMobileNav.value ?? String(route.name || 'download'))
const currentNav = computed(() => allNavItems.find((n) => n.name === route.name) || allNavItems[0])
const activeJobCount = computed(
  () => Number(store.overview?.queued_count || 0) + (store.overview?.running ? 1 : 0)
)

const diskInfo = computed(() => {
  const currentJobId = store.overview?.current_job?.id
  const liveFree = currentJobId != null ? store.schedulerStatus[currentJobId]?.free_bytes : undefined
  const free = Number(liveFree ?? store.overview?.disk?.free_bytes ?? 0)
  const total = Number(store.overview?.disk?.total_bytes || 0)
  const used = total > 0 ? Math.max(0, total - free) : 0
  const pct = total > 0 ? Math.min(100, Math.round((used / total) * 100)) : 0
  return {
    freeText: free > 0 ? formatBytes(free) : '—',
    totalText: total > 0 ? formatBytes(total) : '',
    pct,
  }
})

const cookieMeta = computed(() => {
  const ph = store.overview?.cookie
  const xh = store.overview?.xh_cookie
  const configured = [
    ph?.configured ? { name: 'PH', ...ph } : null,
    xh?.configured ? { name: 'xH', ...xh } : null,
  ].filter((cookie) => cookie !== null)
  if (configured.length === 0) {
    return { text: 'Cookie 未配置', dot: 'bg-amber-500 status-dot-glow-amber' }
  }
  const invalid = configured.filter((c) => c.valid === false)
  if (invalid.length > 0) {
    const prefix =
      configured.length > 1 || invalid[0].name === 'xH'
        ? `${invalid.map((c) => c.name).join('/')} `
        : ''
    return { text: `${prefix}Cookie 失效`, dot: 'bg-red-500 status-dot-glow-red' }
  }
  if (configured.some((c) => c.valid === true)) {
    return { text: 'Cookie 有效', dot: 'bg-emerald-500 status-dot-glow-emerald' }
  }
  return { text: 'Cookie 已配置', dot: 'bg-zinc-400' }
})

async function handleLogout() {
  if (loggingOut.value) return
  loggingOut.value = true
  mobileAccountOpen.value = false
  try {
    await store.logout((finish) =>
      runAuthTransition('logout', async () => {
        finish()
        await router.replace({ name: 'login' })
      }),
    )
  } catch (err: unknown) {
    store.notify(`退出登录失败，请重试。 ${getErrorMessage(err)}`, 'error')
  } finally {
    loggingOut.value = false
  }
}

onMounted(() => {
  if (!store.overviewLoaded && !store.hydratedFromCache) {
    store.refreshOverview()
  }
})
</script>

<template>
  <div :class="['auth-scene min-h-dvh flex bg-background text-foreground', { 'auth-scene-leaving': authTransition.visible && authTransition.kind === 'logout' }]" :inert="authTransition.visible">
    <!-- Desktop Sidebar: crisp elevated rail with signature warm-orange active accent -->
    <aside
      :class="[
        'sidebar-rail hidden md:flex flex-col shrink-0 overflow-hidden border-r border-border bg-sidebar sticky top-0 h-dvh transition-[width] duration-200 ease-[cubic-bezier(0.22,1,0.36,1)]',
        collapsed ? 'w-[64px]' : 'w-[240px]',
      ]"
    >
      <!-- Brand (left-padded 16px so 32px icon is centered in 64px rail with zero horizontal jump) -->
      <div class="h-14 px-4 flex items-center gap-2.5 border-b border-border/80 shrink-0 overflow-hidden">
        <BrandMark class="w-8 h-8 shrink-0 drop-shadow-[0_1px_2px_rgba(0,0,0,0.12)]" />
        <div
          :class="[
            'w-[164px] shrink-0 flex items-center whitespace-nowrap transition-opacity duration-150',
            collapsed ? 'opacity-0 pointer-events-none' : 'opacity-100 delay-75',
          ]"
        >
          <div class="leading-none">
            <div class="flex items-center gap-1.5">
              <span class="text-[15px] font-bold tracking-tight text-foreground">PH-DL</span>
              <span class="rounded-md bg-secondary px-1.5 py-0.5 text-[10px] font-medium tabular-nums text-muted-foreground ring-1 ring-inset ring-border/70">
                {{ APP_VERSION_LABEL }}
              </span>
            </div>
            <div class="text-[11px] text-muted-foreground mt-0.5">Video Sync</div>
          </div>
        </div>
      </div>

      <!-- Grouped Navigation -->
      <div
        :class="[
          'flex-1 overflow-y-auto overflow-x-hidden px-3.5 py-3 transition-all duration-200',
          collapsed ? 'space-y-1' : 'space-y-4',
        ]"
      >
        <div v-for="(group, groupIdx) in navGroups" :key="group.label" class="space-y-1">
          <div
            v-if="groupIdx > 0"
            :class="[
              'mx-1.5 bg-border/80 transition-all duration-200',
              collapsed ? 'my-2 h-px opacity-100' : 'my-0 h-0 opacity-0',
            ]"
          />
          <div
            :class="[
              'px-2.5 flex items-center text-[11px] font-semibold uppercase tracking-wider text-muted-foreground/80 whitespace-nowrap overflow-hidden transition-all duration-200',
              collapsed ? 'h-0 opacity-0' : 'h-6 opacity-100 delay-75',
            ]"
          >
            {{ group.label }}
          </div>
          <RouterLink
            v-for="item in group.items"
            :key="item.name"
            :to="item.path"
            :title="collapsed ? item.label : undefined"
            :class="[
              'group relative flex items-center h-9 px-2.5 gap-2.5 rounded-md text-[13px] whitespace-nowrap overflow-hidden transition-[transform,background-color,color,box-shadow] duration-150 ease-[cubic-bezier(0.22,1,0.36,1)] active:scale-[0.97] motion-reduce:active:scale-100 no-underline',
              route.name === item.name
                ? [
                    'bg-secondary text-foreground font-medium',
                    collapsed ? 'ring-1 ring-border/80 shadow-2xs' : '',
                  ]
                : 'text-muted-foreground hover:text-foreground hover:bg-accent/80',
            ]"
            @pointerdown="handleNavPointerDown(item.name, $event)"
          >
            <span
              v-for="r in navRipples.filter((rip) => rip.name === item.name)"
              :key="r.id"
              class="btn-ripple-circle"
              :style="{
                left: `${r.x}px`,
                top: `${r.y}px`,
                width: `${r.size}px`,
                height: `${r.size}px`,
                backgroundColor: 'rgba(128, 128, 128, 0.14)',
              }"
            />
            <span
              aria-hidden="true"
              :class="[
                'absolute left-0 top-2.5 bottom-2.5 w-[3px] rounded-r-full bg-brand transition-[opacity,transform] duration-150 ease-[cubic-bezier(0.22,1,0.36,1)]',
                route.name === item.name && !collapsed ? 'opacity-100 scale-y-100' : 'opacity-0 scale-y-0',
              ]"
            />
            <component
              :is="item.icon"
              :class="['w-4 h-4 shrink-0 transition-colors duration-150', route.name === item.name ? 'text-brand' : '']"
            />
            <span
              :class="[
                'flex-1 truncate transition-opacity duration-150',
                collapsed ? 'opacity-0 pointer-events-none' : 'opacity-100 delay-75',
              ]"
            >
              {{ item.label }}
            </span>
            <span
              v-if="item.name === 'jobs' && activeJobCount > 0"
              :class="[
                'shrink-0 bg-brand text-brand-foreground transition-opacity duration-150',
                collapsed
                  ? 'absolute top-1.5 right-1.5 w-1.5 h-1.5 rounded-full status-dot-glow-brand animate-pulse'
                  : 'min-w-[18px] h-[18px] px-1 rounded-full text-[10px] font-semibold tabular-nums flex items-center justify-center',
              ]"
            >
              {{ collapsed ? '' : activeJobCount }}
            </span>
          </RouterLink>
        </div>
      </div>

      <!-- Sidebar Footer -->
      <div class="p-3.5 border-t border-border/80 shrink-0 overflow-hidden">
        <div
          :class="[
            'overflow-hidden transition-all duration-200 ease-[cubic-bezier(0.22,1,0.36,1)]',
            collapsed ? 'max-h-0 opacity-0 mb-0' : 'max-h-28 opacity-100 mb-2',
          ]"
        >
          <div class="w-[211px] rounded-xl border border-border bg-background/70 dark:bg-card px-3.5 py-2.5 space-y-1.5">
            <div class="flex items-center justify-between text-xs whitespace-nowrap">
              <span class="inline-flex items-center gap-1.5 text-muted-foreground">
                <HardDrive class="w-3.5 h-3.5 shrink-0 text-brand/85" />
                可用空间
              </span>
              <span class="font-semibold text-foreground tabular-nums">{{ diskInfo.freeText }}</span>
            </div>
            <Progress v-if="diskInfo.totalText" :model-value="diskInfo.pct" class="h-1.5" />
            <div
              v-if="diskInfo.totalText"
              class="flex justify-between text-[11px] text-muted-foreground tabular-nums whitespace-nowrap"
            >
              <span>已用 {{ diskInfo.pct }}%</span>
              <span>{{ diskInfo.totalText }}</span>
            </div>
          </div>
        </div>

        <Button
          variant="ghost"
          size="sm"
          class="w-full h-9 justify-start px-2.5 gap-2.5 rounded-md text-muted-foreground hover:text-foreground overflow-hidden"
          :title="collapsed ? '退出登录' : undefined"
          :disabled="loggingOut"
          @click="handleLogout"
        >
          <LogOut class="w-4 h-4 shrink-0" />
          <span
            :class="[
              'whitespace-nowrap transition-opacity duration-150',
              collapsed ? 'opacity-0' : 'opacity-100 delay-75',
            ]"
          >
            退出登录
          </span>
        </Button>
      </div>
    </aside>

    <!-- Main Layered Column -->
    <div class="flex-1 flex flex-col min-w-0 bg-background">
      <!-- Top Header Bar -->
      <header
        class="pt-[env(safe-area-inset-top,0px)] pl-[max(0.75rem,env(safe-area-inset-left,0px))] pr-[max(0.75rem,env(safe-area-inset-right,0px))] sm:px-4 md:px-6 border-b border-border bg-sidebar/[0.97] md:bg-header md:backdrop-blur-md sticky top-0 z-20"
      >
        <div class="h-14 w-full flex items-center justify-between gap-2 sm:gap-3">
        <div class="flex items-center gap-2 min-w-0">
          <Button
            variant="outline"
            size="icon"
            class="hidden md:inline-flex h-7 w-7 text-muted-foreground hover:text-foreground border-border/80"
            title="切换侧边栏"
            @click="collapsed = !collapsed"
          >
            <PanelLeft class="w-3.5 h-3.5" />
          </Button>

          <RouterLink
            to="/"
            class="md:hidden inline-flex items-center shrink-0 no-underline active:scale-95 transition-transform"
            aria-label="PH-DL 首页"
          >
            <BrandMark class="w-6 h-6 drop-shadow-[0_1px_2px_rgba(0,0,0,0.12)]" />
          </RouterLink>

          <div class="hidden md:block h-4 w-px bg-border mx-1" />

          <nav class="flex items-center gap-1.5 text-sm min-w-0">
            <span class="text-muted-foreground hidden md:inline">PH-DL</span>
            <ChevronRight class="w-3.5 h-3.5 text-muted-foreground/60 hidden md:inline" />
            <span class="font-semibold md:font-medium text-foreground truncate">{{ currentNav.label }}</span>
          </nav>
        </div>

        <div class="flex items-center gap-1.5 sm:gap-2 shrink-0">
          <RouterLink v-if="store.overviewLoaded" to="/settings" class="no-underline">
            <Badge variant="outline" :dot="cookieMeta.dot" class="hover:bg-accent cursor-pointer h-8 sm:h-7 px-2.5 text-[11px] sm:text-xs max-w-[126px] sm:max-w-none">
              <span class="truncate">{{ cookieMeta.text }}</span>
            </Badge>
          </RouterLink>

          <Badge
            variant="outline"
            :dot="
              store.wsConnected
                ? 'bg-emerald-500 status-dot-glow-emerald'
                : 'bg-zinc-400'
            "
            class="h-8 w-8 sm:h-7 sm:min-w-[82px] px-0 justify-center sm:w-auto sm:px-2.5"
            :title="store.wsConnected ? 'WebSocket 实时同步已连接' : '连接中断，正在重连'"
          >
            <span class="hidden sm:inline">{{ store.wsConnected ? '实时同步' : '重连中' }}</span>
          </Badge>

          <ThemeToggleButton size-class="h-8 w-8 sm:h-7 sm:w-7" />

          <!-- Desktop Account Shortcut (>= md) -->
          <RouterLink
            v-if="store.overviewLoaded && (store.accountAvatarUrl || store.accountUsername)"
            to="/settings"
            class="hidden md:inline-flex h-7 items-center justify-start gap-1.5 rounded-full border border-border/80 bg-card pl-0.5 pr-2 text-xs text-foreground/90 no-underline transition-colors hover:bg-accent"
            :title="`${store.accountUsername || '本地账号'} · 点击进入系统设置更换头像`"
          >
            <span class="flex h-6 w-6 shrink-0 items-center justify-center overflow-hidden rounded-full bg-secondary text-muted-foreground">
              <img
                v-if="store.accountAvatarUrl && !headerAvatarBroken"
                :key="store.accountAvatarUrl"
                :src="store.accountAvatarUrl"
                alt=""
                class="h-full w-full object-cover"
                @error="headerAvatarBroken = true"
              />
              <UserRound v-else class="w-3.5 h-3.5" />
            </span>
            <span v-if="store.accountUsername" class="max-w-24 truncate font-medium">
              {{ store.accountUsername }}
            </span>
          </RouterLink>

          <!-- Mobile Account & System Popover (< md) -->
          <PopoverRoot v-model:open="mobileAccountOpen">
            <PopoverTrigger as-child>
              <button
                type="button"
                class="md:hidden inline-flex h-8 w-8 items-center justify-center rounded-full border border-border/80 bg-card p-0.5 text-foreground/90 transition-all cursor-pointer active:scale-95 hover:bg-accent data-[state=open]:border-brand/45 data-[state=open]:ring-2 data-[state=open]:ring-brand/15 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                aria-label="账号与系统信息"
              >
                <span class="flex h-6 w-6 shrink-0 items-center justify-center overflow-hidden rounded-full bg-secondary text-muted-foreground">
                  <img
                    v-if="store.accountAvatarUrl && !headerAvatarBroken"
                    :key="store.accountAvatarUrl"
                    :src="store.accountAvatarUrl"
                    alt=""
                    class="h-full w-full object-cover"
                    @error="headerAvatarBroken = true"
                  />
                  <UserRound v-else class="w-3.5 h-3.5" />
                </span>
              </button>
            </PopoverTrigger>
            <PopoverPortal>
              <PopoverContent
                side="bottom"
                align="end"
                :side-offset="8"
                :collision-padding="{ top: 12, right: 12, bottom: 72, left: 12 }"
                class="md:hidden z-50 w-[min(17.5rem,calc(100vw-1.5rem))] rounded-2xl border border-border bg-popover/98 backdrop-blur-md p-3 text-popover-foreground shadow-xl outline-none space-y-2.5 animate-popover-in"
              >
                <div class="flex items-center gap-2.5 px-0.5">
                  <span class="flex h-9 w-9 shrink-0 items-center justify-center overflow-hidden rounded-full border border-border/80 bg-secondary text-muted-foreground">
                    <img
                      v-if="store.accountAvatarUrl && !headerAvatarBroken"
                      :key="store.accountAvatarUrl"
                      :src="store.accountAvatarUrl"
                      alt=""
                      class="h-full w-full object-cover"
                      @error="headerAvatarBroken = true"
                    />
                    <UserRound v-else class="w-4 h-4" />
                  </span>
                  <div class="min-w-0 flex-1">
                    <div class="flex items-center gap-1.5 min-w-0">
                      <span class="text-sm font-semibold text-foreground truncate">
                        {{ store.accountUsername || 'PH-DL 控制台' }}
                      </span>
                      <span class="shrink-0 rounded-md bg-secondary px-1.5 py-0.5 text-[10px] font-medium tabular-nums text-muted-foreground ring-1 ring-inset ring-border/70">
                        {{ APP_VERSION_LABEL }}
                      </span>
                    </div>
                    <div class="mt-0.5 flex items-center gap-1.5 text-[11px] text-muted-foreground">
                      <span
                        :class="[
                          'w-1.5 h-1.5 rounded-full shrink-0',
                          store.wsConnected ? 'bg-emerald-500 status-dot-glow-emerald' : 'bg-zinc-400',
                        ]"
                      />
                      <span>{{ store.wsConnected ? '实时同步已连接' : '连接中断，正在重连' }}</span>
                    </div>
                  </div>
                </div>

                <div class="rounded-xl border border-border bg-surface-subtle/80 dark:bg-card px-3 py-2.5 space-y-1.5">
                  <div class="flex items-center justify-between text-xs">
                    <span class="inline-flex items-center gap-1.5 text-muted-foreground">
                      <HardDrive class="w-3.5 h-3.5 shrink-0 text-brand/85" />
                      可用空间
                    </span>
                    <span class="font-semibold text-foreground tabular-nums">{{ diskInfo.freeText }}</span>
                  </div>
                  <Progress v-if="diskInfo.totalText" :model-value="diskInfo.pct" class="h-1.5" />
                  <div
                    v-if="diskInfo.totalText"
                    class="flex justify-between text-[11px] text-muted-foreground tabular-nums"
                  >
                    <span>已用 {{ diskInfo.pct }}%</span>
                    <span>{{ diskInfo.totalText }}</span>
                  </div>
                </div>

                <div class="grid grid-cols-2 gap-1.5 pt-0.5">
                  <Button
                    variant="outline"
                    size="sm"
                    class="h-9 w-full"
                    @click="mobileAccountOpen = false; router.push('/settings')"
                  >
                    <Settings class="w-3.5 h-3.5" />
                    系统设置
                  </Button>
                  <Button
                    variant="outline"
                    size="sm"
                    class="h-9 w-full text-muted-foreground hover:text-red-600 hover:border-red-500/30 hover:bg-red-500/8"
                    :disabled="loggingOut"
                    @click="handleLogout"
                  >
                    <LogOut class="w-3.5 h-3.5" />
                    退出登录
                  </Button>
                </div>
              </PopoverContent>
            </PopoverPortal>
          </PopoverRoot>
        </div>
        </div>
      </header>

      <!-- Main Content Canvas -->
      <main class="flex-1 w-full max-w-[1480px] mx-auto px-3.5 sm:px-5 md:px-8 lg:px-10 pt-3.5 sm:pt-6 md:pt-7 pb-[calc(4.75rem+env(safe-area-inset-bottom,0px))] md:pb-7">
        <slot />
      </main>
    </div>

    <!-- Mobile Bottom Tab Bar (< md) -->
    <nav
      aria-label="主导航"
      class="mobile-bottom-nav fixed bottom-0 inset-x-0 z-30 md:hidden border-t border-border/85 bg-sidebar/[0.98] pb-[env(safe-area-inset-bottom,0px)] pl-[env(safe-area-inset-left,0px)] pr-[env(safe-area-inset-right,0px)] shadow-[0_-2px_12px_-6px_rgba(9,9,11,0.08)] dark:shadow-[0_-2px_12px_-6px_rgba(0,0,0,0.4)]"
    >
      <div class="grid grid-cols-6 h-14 px-1">
        <RouterLink
          v-for="item in mobileNavItems"
          :key="item.name"
          :to="item.path"
          :aria-current="activeMobileNav === item.name ? 'page' : undefined"
          :class="[
            'relative flex flex-col items-center justify-center gap-1 rounded-lg text-[10px] leading-none no-underline select-none touch-manipulation transition-colors duration-100',
            activeMobileNav === item.name
              ? 'text-foreground font-semibold'
              : 'text-muted-foreground',
          ]"
          @pointerdown="preloadRouteByPath(item.path)"
          @click="handleMobileNavClick(item.name, item.path)"
        >
          <span
            aria-hidden="true"
            :class="[
              'absolute top-0 left-1/2 -translate-x-1/2 h-[2.5px] w-6 rounded-b-full bg-brand transition-opacity duration-100',
              activeMobileNav === item.name ? 'opacity-100' : 'opacity-0',
            ]"
          />
          <span class="relative inline-flex items-center justify-center">
            <component
              :is="item.icon"
              :class="['w-[18px] h-[18px]', activeMobileNav === item.name ? 'text-brand' : '']"
            />
            <span
              v-if="item.name === 'jobs' && activeJobCount > 0"
              class="absolute -top-1.5 -right-2.5 min-w-[15px] h-[15px] px-1 rounded-full bg-brand text-brand-foreground text-[9px] font-semibold tabular-nums flex items-center justify-center ring-2 ring-sidebar"
            >
              {{ activeJobCount > 99 ? '99+' : activeJobCount }}
            </span>
          </span>
          <span class="truncate">{{ item.label }}</span>
        </RouterLink>
      </div>
    </nav>
  </div>
</template>

<style scoped>
.sidebar-rail {
  contain: layout style;
}

.mobile-bottom-nav {
  contain: layout style paint;
  transform: translate3d(0, 0, 0);
}
</style>

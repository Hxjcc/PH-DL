import { computed, nextTick, ref } from 'vue'

const STORAGE_KEY = 'phdl-theme'
const THEME_COLORS = {
  light: '#f8f8fa',
  dark: '#09090b',
}
type Theme = keyof typeof THEME_COLORS
type ColorScheme = Theme | 'light dark'

function getSystemTheme(): Theme {
  if (typeof window !== 'undefined' && window.matchMedia?.('(prefers-color-scheme: dark)').matches) {
    return 'dark'
  }
  return 'light'
}

function readStoredOverride(): Theme | '' {
  try {
    const saved = localStorage.getItem(STORAGE_KEY)
    if (saved === 'dark' || saved === 'light') return saved
  } catch {}
  return ''
}

function detectInitialTheme(): Theme {
  const override = readStoredOverride()
  if (override) return override
  if (typeof document !== 'undefined' && document.documentElement.classList.contains('dark')) {
    return 'dark'
  }
  return getSystemTheme()
}

const theme = ref(detectInitialTheme())
let activeTransition: ViewTransition | null = null
let fallbackTimer: ReturnType<typeof setTimeout> | null = null
let transitionClassTimer: ReturnType<typeof setTimeout> | null = null

function clearTransitionClassTimer() {
  if (transitionClassTimer !== null) {
    clearTimeout(transitionClassTimer)
    transitionClassTimer = null
  }
}

function scheduleRemoveTransitionClass(root: HTMLElement) {
  clearTransitionClassTimer()
  // Defer removing the global `* { transition: none }` class until slightly after
  // ViewTransition teardown so the full-document style recalc never causes an
  // end-of-animation hitch on mobile.
  transitionClassTimer = setTimeout(() => {
    transitionClassTimer = null
    if (!activeTransition) {
      root.classList.remove('theme-view-transition')
    }
  }, 60)
}

function syncThemeColorMeta(rendered: Theme) {
  if (typeof document === 'undefined') return
  const themeMeta = document.querySelector<HTMLMetaElement>('meta[name="theme-color"]')
  if (themeMeta) {
    themeMeta.content = THEME_COLORS[rendered] || THEME_COLORS.light
  }
}

function syncThemeDocumentMeta(rendered: Theme, metaScheme: ColorScheme, { syncThemeColor = true } = {}) {
  if (typeof document === 'undefined') return
  document.documentElement.classList.toggle('dark', rendered === 'dark')
  const schemeMeta = document.querySelector<HTMLMetaElement>('meta[name="color-scheme"]')
  if (schemeMeta) {
    schemeMeta.content = metaScheme
  }
  if (syncThemeColor) {
    syncThemeColorMeta(rendered)
  }
}

function applyTheme(next: Theme, { persist = true, syncThemeColor = true } = {}) {
  const normalized = next === 'dark' ? 'dark' : 'light'
  theme.value = normalized

  let metaScheme: ColorScheme = normalized
  if (persist) {
    const systemPref = getSystemTheme()
    if (normalized === systemPref) {
      metaScheme = 'light dark'
      try {
        localStorage.removeItem(STORAGE_KEY)
      } catch {}
    } else {
      try {
        localStorage.setItem(STORAGE_KEY, normalized)
      } catch {}
    }
  } else {
    metaScheme = readStoredOverride() || 'light dark'
  }

  syncThemeDocumentMeta(normalized, metaScheme, { syncThemeColor })
}

if (typeof window !== 'undefined') {
  window.addEventListener('storage', (event) => {
    if (event.key !== STORAGE_KEY) return
    const override = event.newValue === 'dark' || event.newValue === 'light' ? event.newValue : ''
    const nextRendered = override || getSystemTheme()
    theme.value = nextRendered
    syncThemeDocumentMeta(nextRendered, override || 'light dark')
  })

  const darkMq = window.matchMedia?.('(prefers-color-scheme: dark)')
  darkMq?.addEventListener?.('change', (event) => {
    // Only follow OS changes when no manual override is stored (never retroactively clear a pinned override).
    if (readStoredOverride()) return
    const nextRendered = event.matches ? 'dark' : 'light'
    theme.value = nextRendered
    syncThemeDocumentMeta(nextRendered, 'light dark')
  })
}

function resolveOrigin(event?: MouseEvent) {
  if (typeof window === 'undefined') return { x: 0, y: 0 }
  const target = event?.currentTarget as Element | null | undefined
  if (target && typeof target.getBoundingClientRect === 'function') {
    const rect = target.getBoundingClientRect()
    if (rect.width > 0 || rect.height > 0) {
      return {
        x: rect.left + rect.width / 2,
        y: rect.top + rect.height / 2,
      }
    }
  }
  if (typeof event?.clientX === 'number' && typeof event?.clientY === 'number' && (event.clientX || event.clientY)) {
    return { x: event.clientX, y: event.clientY }
  }
  return { x: window.innerWidth - 40, y: 28 }
}

function transitionTheme(next: Theme, event?: MouseEvent) {
  const normalized = next === 'dark' ? 'dark' : 'light'
  if (normalized === theme.value) return

  if (typeof document === 'undefined' || typeof window === 'undefined') {
    applyTheme(normalized)
    return
  }

  const reducedMotion = window.matchMedia?.('(prefers-reduced-motion: reduce)').matches
  if (reducedMotion) {
    applyTheme(normalized)
    return
  }

  if (typeof document.startViewTransition !== 'function') {
    const root = document.documentElement
    root.classList.add('theme-fallback-transition')
    applyTheme(normalized)
    if (fallbackTimer !== null) clearTimeout(fallbackTimer)
    fallbackTimer = setTimeout(() => {
      root.classList.remove('theme-fallback-transition')
      fallbackTimer = null
    }, 320)
    return
  }

  if (activeTransition) {
    try {
      activeTransition.skipTransition?.()
    } catch {}
    activeTransition = null
  }

  const root = document.documentElement
  const isCoarsePointer = Boolean(window.matchMedia?.('(pointer: coarse)')?.matches)
  const { x, y } = resolveOrigin(event)
  const vw = Math.max(window.innerWidth, root.clientWidth, window.visualViewport?.width || 0)
  const vh = Math.max(window.innerHeight, root.clientHeight, window.visualViewport?.height || 0)
  const endRadius = Math.ceil(Math.hypot(Math.max(x, vw - x), Math.max(y, vh - y)) * 1.04)

  clearTransitionClassTimer()
  let transition: ViewTransition
  try {
    transition = document.startViewTransition(async () => {
      // Batch disabling transitions with the theme class toggle inside the callback so
      // capturing the old snapshot pays zero style recalc and the new snapshot pays only one.
      root.classList.add('theme-view-transition')
      // Defer updating <meta name="theme-color"> until the View Transition finishes so Android
      // Chrome's native toolbar repaint never competes with the transition frames.
      applyTheme(normalized, { syncThemeColor: false })
      await nextTick()
    })
  } catch {
    root.classList.remove('theme-view-transition')
    applyTheme(normalized)
    return
  }

  activeTransition = transition

  transition.ready
    .then(() => {
      // On mobile GPUs (high DPR), animating `clip-path: circle()` re-rasterizes a full-screen
      // mask every frame and drops FPS. Use a pure compositor-only `opacity` crossfade on coarse
      // pointers for locked 60/120fps, while keeping the circular ripple on fine-pointer desktops.
      if (isCoarsePointer) {
        root.animate(
          { opacity: [0, 1] },
          {
            duration: 280,
            easing: 'cubic-bezier(0.22, 1, 0.36, 1)',
            fill: 'forwards',
            pseudoElement: '::view-transition-new(root)',
          }
        )
      } else {
        root.animate(
          {
            clipPath: [
              `circle(0px at ${x}px ${y}px)`,
              `circle(${endRadius}px at ${x}px ${y}px)`,
            ],
          },
          {
            duration: 420,
            easing: 'cubic-bezier(0.4, 0, 0.2, 1)',
            fill: 'forwards',
            pseudoElement: '::view-transition-new(root)',
          }
        )
      }
    })
    .catch(() => {
      syncThemeColorMeta(normalized)
      if (activeTransition === transition) {
        activeTransition = null
      }
      scheduleRemoveTransitionClass(root)
    })

  transition.finished
    .catch(() => {})
    .finally(() => {
      syncThemeColorMeta(normalized)
      if (activeTransition === transition) {
        activeTransition = null
      }
      scheduleRemoveTransitionClass(root)
    })
}

export function useTheme() {
  const isDark = computed(() => theme.value === 'dark')

  function setTheme(next: Theme, event?: MouseEvent) {
    transitionTheme(next, event)
  }

  function toggleTheme(event?: MouseEvent) {
    transitionTheme(theme.value === 'dark' ? 'light' : 'dark', event)
  }

  return {
    theme,
    isDark,
    setTheme,
    toggleTheme,
  }
}

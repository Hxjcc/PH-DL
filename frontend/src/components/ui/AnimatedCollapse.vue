<script setup lang="ts">
import { nextTick, onBeforeUnmount, onMounted, ref, watch } from 'vue'

const props = withDefaults(defineProps<{
  open?: boolean
  paused?: boolean
  contentKey?: string | number | boolean
}>(), {
  open: false,
  paused: false,
  contentKey: '',
})

const emit = defineEmits<{ 'after-enter': []; 'after-leave': []; 'after-resize': [] }>()

type Phase = 'enter' | 'leave' | 'resize'

const ENTER_DURATION_MS = 280
const LEAVE_DURATION_MS = 240
const RESIZE_DURATION_MS = 240

const supportsIntrinsicSize =
  typeof CSS !== 'undefined' &&
  typeof CSS.supports === 'function' &&
  CSS.supports('interpolate-size', 'allow-keywords')

const wrapper = ref<HTMLElement | null>(null)
const content = ref<HTMLElement | null>(null)

let fallbackTimer: ReturnType<typeof setTimeout> | null = null
let rafId: number | null = null
let animToken = 0
let activePhase: Phase | null = null

function prefersReducedMotion() {
  return typeof window !== 'undefined' && Boolean(window.matchMedia?.('(prefers-reduced-motion: reduce)')?.matches)
}

function isMotionDisabled() {
  return prefersReducedMotion() || (typeof document !== 'undefined' && document.hidden)
}

function clearFallback() {
  if (fallbackTimer) {
    clearTimeout(fallbackTimer)
    fallbackTimer = null
  }
}

function clearRafs() {
  if (typeof cancelAnimationFrame === 'function') {
    if (rafId !== null) {
      cancelAnimationFrame(rafId)
      rafId = null
    }
  } else {
    rafId = null
  }
}

function clearPending() {
  clearFallback()
  clearRafs()
}

function clearInlineOverrides() {
  const el = wrapper.value
  if (!el) return
  el.style.transition = ''
  el.style.blockSize = ''
}

function applySettledState(isOpen: boolean) {
  const el = wrapper.value
  if (!el) return
  if (supportsIntrinsicSize) {
    clearInlineOverrides()
    return
  }
  el.style.transition = 'none'
  el.style.blockSize = isOpen ? 'auto' : '0px'
}

function measureContentHeight() {
  const inner = content.value
  if (!inner) return 0
  const rectH = inner.getBoundingClientRect().height
  return Math.ceil(Math.max(rectH, inner.scrollHeight || 0))
}

function emitSettled(phase: Phase) {
  if (phase === 'enter') emit('after-enter')
  else if (phase === 'leave') emit('after-leave')
  else emit('after-resize')
}

function finishTransition(token: number, phase: Phase) {
  if (token !== animToken) return
  clearPending()
  activePhase = null
  if (phase === 'leave') {
    if (!props.open) {
      applySettledState(false)
      emit('after-leave')
    }
  } else if (props.open) {
    applySettledState(true)
    emitSettled(phase)
  }
}

function fallbackDelayFor(phase: Phase) {
  if (phase === 'enter') return ENTER_DURATION_MS + 80
  if (phase === 'leave') return LEAVE_DURATION_MS + 80
  return RESIZE_DURATION_MS + 80
}

function scheduleFallback(token: number, phase: Phase, extraMs = 0) {
  clearFallback()
  // The view host pauses the CSS transition while hidden. Its timeout must wait too.
  if (props.paused) return
  fallbackTimer = setTimeout(() => finishTransition(token, phase), fallbackDelayFor(phase) + extraMs)
}

function animateHeight(fromPx: number, toPx: number, phase: Phase) {
  const el = wrapper.value
  if (!el) return
  clearPending()
  const token = ++animToken

  const skipAnimation = isMotionDisabled() || Math.abs(toPx - fromPx) < 1

  if (skipAnimation) {
    activePhase = null
    applySettledState(phase !== 'leave')
    emitSettled(phase)
    return
  }

  activePhase = phase
  el.style.transition = 'none'
  el.style.blockSize = `${fromPx}px`

  const startTransition = () => {
    if (token !== animToken || !wrapper.value) return
    wrapper.value.style.transition = ''
    // When native intrinsic interpolation is supported, release to `auto` on enter/resize so
    // the browser interpolates cleanly to the natural block-size without a second layout lock.
    wrapper.value.style.blockSize =
      supportsIntrinsicSize && phase !== 'leave' ? '' : `${toPx}px`
    scheduleFallback(token, phase)
  }

  // Commit the initial fixed block-size cleanly, then start the transition on the next VSync frame.
  void el.offsetHeight
  if (typeof requestAnimationFrame === 'function') {
    scheduleFallback(token, phase, 60)
    rafId = requestAnimationFrame(() => {
      rafId = null
      startTransition()
    })
  } else {
    startTransition()
  }
}

function onTransitionEnd(e: TransitionEvent) {
  if (
    e.target !== wrapper.value ||
    (e.propertyName !== 'block-size' && e.propertyName !== 'height') ||
    !activePhase
  ) {
    return
  }
  finishTransition(animToken, activePhase)
}

onMounted(() => {
  applySettledState(props.open)
})

watch(
  [() => props.open, () => props.contentKey, () => props.paused],
  async ([isOpen, key], [wasOpen, oldKey]) => {
    const el = wrapper.value
    if (!el) return
    if (isOpen !== wasOpen) {
      if (supportsIntrinsicSize) {
        clearPending()
        const token = ++animToken
        const phase: Phase = isOpen ? 'enter' : 'leave'
        clearInlineOverrides()
        if (isMotionDisabled()) {
          activePhase = null
          emitSettled(phase)
          return
        }
        activePhase = phase
        scheduleFallback(token, phase)
        return
      }

      if (isOpen) {
        const startHeight = Math.ceil(el.getBoundingClientRect().height)
        // Lock current height before Vue mounts/patches slot content so the frame never jumps to auto.
        el.style.transition = 'none'
        el.style.blockSize = `${startHeight}px`
        await nextTick()
        if (!props.open) return
        const targetHeight = measureContentHeight()
        animateHeight(startHeight, targetHeight, 'enter')
      } else {
        const startHeight = Math.ceil(el.getBoundingClientRect().height)
        animateHeight(startHeight, 0, 'leave')
      }
      return
    }
    if (key === oldKey) {
      if (activePhase) scheduleFallback(animToken, activePhase)
      return
    }
    if (!isOpen) return
    const startHeight = Math.ceil(el.getBoundingClientRect().height)
    // Freeze block-size before slot content swaps so block-size:auto never flashes the new size for 1 frame.
    el.style.transition = 'none'
    el.style.blockSize = `${startHeight}px`
    await nextTick()
    if (!props.open) return
    const targetHeight = measureContentHeight()
    const resizePhase: Phase = activePhase === 'enter' ? 'enter' : 'resize'
    if (Math.abs(targetHeight - startHeight) >= 1) {
      animateHeight(startHeight, targetHeight, resizePhase)
    } else {
      clearPending()
      activePhase = null
      applySettledState(true)
      emitSettled(resizePhase)
    }
  }
)

onBeforeUnmount(() => {
  animToken += 1
  clearPending()
})
</script>

<template>
  <div
    ref="wrapper"
    :class="['animated-collapse', { 'is-open': open }]"
    :inert="!open"
    :aria-hidden="!open"
    @transitionend="onTransitionEnd"
  >
    <div ref="content" class="collapse-content">
      <slot />
    </div>
  </div>
</template>

<style scoped>
/*
 * Pure block-size clip reveal without simultaneous opacity/transform transitions on the resizing
 * container avoids Blink allocating & re-rasterizing a full-width GPU RenderSurface on every frame.
 */
.animated-collapse {
  interpolate-size: allow-keywords;
  block-size: 0;
  overflow: clip;
  contain: layout style paint;
  transition: block-size 240ms cubic-bezier(0.28, 0.12, 0.2, 1);
}

.animated-collapse.is-open {
  block-size: auto;
  transition: block-size 280ms cubic-bezier(0.28, 0.12, 0.2, 1);
}

.collapse-content {
  display: flow-root;
}

@media (prefers-reduced-motion: reduce) {
  .animated-collapse,
  .animated-collapse.is-open {
    transition: none;
  }
}
</style>

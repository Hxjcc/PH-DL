<script setup lang="ts">
import { computed, onMounted, ref, watch } from 'vue'
import {
  isAvatarDecoded,
  markAvatarBroken,
  markAvatarDecoded,
  preloadAndDecodeAvatar,
  resolveEffectiveAvatarSrc,
} from '../utils/avatarCache'

const props = withDefaults(
  defineProps<{
    src?: string
    fallbackSrc?: string
    width: number
    height: number
    loading?: 'eager' | 'lazy'
    fetchpriority?: 'high' | 'low'
    containerClass?: string
    imgClass?: string
    fallbackClass?: string
    alt?: string
    decorative?: boolean
  }>(),
  {
    src: '',
    fallbackSrc: '',
    loading: 'eager',
    fetchpriority: undefined,
    containerClass: '',
    imgClass: '',
    fallbackClass: '',
    alt: '',
    decorative: true,
  },
)

const targetSrc = computed(() => resolveEffectiveAvatarSrc(props.src, props.fallbackSrc))
const hasExplicitPosition = computed(() =>
  /(?:^|\s)(?:[a-z0-9-]+:)*(?:absolute|fixed|sticky|static)(?:\s|$)/.test(props.containerClass),
)
const displayedSrc = ref(targetSrc.value)
const revealed = ref(Boolean(displayedSrc.value && isAvatarDecoded(displayedSrc.value)))
const imgRef = ref<HTMLImageElement | null>(null)
let swapSeq = 0

function revealDecoded(el: HTMLImageElement, src: string) {
  if (!src || displayedSrc.value !== src) return
  const finish = () => {
    if (displayedSrc.value !== src) return
    markAvatarDecoded(src)
    revealed.value = true
  }
  if (typeof el.decode === 'function') {
    void el.decode().then(finish, finish)
  } else {
    finish()
  }
}

onMounted(() => {
  const el = imgRef.value
  if (el && displayedSrc.value && el.complete && el.naturalWidth > 0) {
    markAvatarDecoded(displayedSrc.value)
    revealed.value = true
  }
})

watch(targetSrc, (nextSrc) => {
  const seq = ++swapSeq
  if (!nextSrc) {
    displayedSrc.value = ''
    revealed.value = false
    return
  }
  if (nextSrc === displayedSrc.value) {
    if (isAvatarDecoded(nextSrc)) revealed.value = true
    return
  }
  if (isAvatarDecoded(nextSrc)) {
    displayedSrc.value = nextSrc
    revealed.value = true
    return
  }
  // Keep the currently visible avatar painted while decoding a refreshed URL off-screen.
  if (displayedSrc.value && revealed.value) {
    void preloadAndDecodeAvatar(nextSrc).then((ok) => {
      if (seq !== swapSeq) return
      if (ok) {
        displayedSrc.value = nextSrc
        revealed.value = true
      } else {
        markAvatarBroken(nextSrc)
      }
    })
    return
  }
  displayedSrc.value = nextSrc
  revealed.value = false
})

function handleLoad() {
  const el = imgRef.value
  if (el && displayedSrc.value) {
    revealDecoded(el, displayedSrc.value)
  }
}

function handleError() {
  const failed = displayedSrc.value
  if (failed) {
    markAvatarBroken(failed)
  }
}
</script>

<template>
  <span
    :class="[
      !hasExplicitPosition && 'relative',
      'inline-flex items-center justify-center overflow-hidden shrink-0',
      displayedSrc ? 'bg-secondary' : fallbackClass || 'bg-secondary',
      containerClass,
    ]"
  >
    <slot v-if="!displayedSrc" name="fallback" />
    <img
      v-if="displayedSrc"
      ref="imgRef"
      :src="displayedSrc"
      :alt="decorative ? '' : alt"
      :aria-hidden="decorative ? 'true' : undefined"
      :width="width"
      :height="height"
      :loading="loading"
      :fetchpriority="fetchpriority"
      decoding="async"
      referrerpolicy="no-referrer"
      :class="[
        'block w-full h-full object-cover transition-opacity duration-180 ease-out motion-reduce:transition-none',
        revealed ? 'opacity-100' : 'opacity-0',
        imgClass,
      ]"
      @load="handleLoad"
      @error="handleError"
    />
  </span>
</template>

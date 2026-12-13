import { ref } from 'vue'
import type { TargetRecord } from '../types/api'

const MAX_WARMED_AVATARS = 160
const MAX_DECODED_AVATARS = 320

const warmedAvatars = new Map<string, HTMLImageElement>()
const decodedAvatarUrls = new Set<string>()
const brokenAvatarUrls = new Set<string>()
const pendingDecodes = new Map<string, Promise<boolean>>()

export const brokenAvatarVersion = ref(0)

function normalizeUrl(url: string | null | undefined): string {
  return String(url || '').trim()
}

function touchDecoded(src: string) {
  if (!src) return
  if (decodedAvatarUrls.has(src)) {
    decodedAvatarUrls.delete(src)
  }
  decodedAvatarUrls.add(src)
  while (decodedAvatarUrls.size > MAX_DECODED_AVATARS) {
    const oldest = decodedAvatarUrls.values().next().value
    if (!oldest) break
    decodedAvatarUrls.delete(oldest)
  }
}

export function markAvatarDecoded(url: string | null | undefined) {
  const src = normalizeUrl(url)
  if (!src) return
  if (brokenAvatarUrls.delete(src)) {
    brokenAvatarVersion.value++
  }
  touchDecoded(src)
}

export function markAvatarBroken(url: string | null | undefined) {
  const src = normalizeUrl(url)
  if (!src) return
  warmedAvatars.delete(src)
  decodedAvatarUrls.delete(src)
  if (!brokenAvatarUrls.has(src)) {
    brokenAvatarUrls.add(src)
    brokenAvatarVersion.value++
  }
}

export function isAvatarBroken(url: string | null | undefined): boolean {
  const src = normalizeUrl(url)
  return Boolean(src && brokenAvatarUrls.has(src))
}

export function isAvatarDecoded(url: string | null | undefined): boolean {
  const src = normalizeUrl(url)
  if (!src || brokenAvatarUrls.has(src)) return false
  if (decodedAvatarUrls.has(src)) return true
  const warmed = warmedAvatars.get(src)
  if (warmed && warmed.complete && warmed.naturalWidth > 0) {
    touchDecoded(src)
    return true
  }
  return false
}

export function resolveTargetAvatarUrls(
  target: Pick<TargetRecord, 'avatar_url' | 'avatar_cache_url'> | null | undefined,
): { primary: string; fallback: string } {
  const cached = normalizeUrl(target?.avatar_cache_url)
  const direct = normalizeUrl(target?.avatar_url)
  if (cached && direct && cached !== direct) {
    return { primary: cached, fallback: direct }
  }
  return { primary: cached || direct, fallback: '' }
}

export function resolveEffectiveAvatarSrc(
  primary: string | null | undefined,
  fallback?: string | null | undefined,
): string {
  // Subscribe reactive callers to broken-URL updates.
  void brokenAvatarVersion.value
  const first = normalizeUrl(primary)
  if (first && !brokenAvatarUrls.has(first)) return first
  const second = normalizeUrl(fallback)
  if (second && !brokenAvatarUrls.has(second)) return second
  return ''
}

function pinWarmedImage(src: string, img: HTMLImageElement) {
  if (warmedAvatars.has(src)) warmedAvatars.delete(src)
  warmedAvatars.set(src, img)
  while (warmedAvatars.size > MAX_WARMED_AVATARS) {
    const oldest = warmedAvatars.keys().next().value
    if (!oldest) break
    warmedAvatars.delete(oldest)
  }
}

export function warmAvatarUrl(url: string | null | undefined) {
  if (typeof Image === 'undefined') return
  const src = normalizeUrl(url)
  if (!src || brokenAvatarUrls.has(src)) return
  const existing = warmedAvatars.get(src)
  if (existing) {
    pinWarmedImage(src, existing)
    if (existing.complete && existing.naturalWidth > 0) {
      touchDecoded(src)
    } else if (typeof existing.decode === 'function') {
      void existing.decode().then(() => touchDecoded(src), () => {})
    }
    return
  }
  const img = new Image()
  img.referrerPolicy = 'no-referrer'
  img.decoding = 'async'
  img.onload = () => {
    if (typeof img.decode === 'function') {
      void img.decode().then(() => touchDecoded(src), () => touchDecoded(src))
    } else {
      touchDecoded(src)
    }
  }
  img.onerror = () => {
    if (warmedAvatars.get(src) === img) warmedAvatars.delete(src)
  }
  img.src = src
  if (img.complete && img.naturalWidth > 0) {
    touchDecoded(src)
  } else if (typeof img.decode === 'function') {
    void img.decode().then(() => touchDecoded(src), () => {})
  }
  pinWarmedImage(src, img)
}

export function preloadAndDecodeAvatar(url: string | null | undefined): Promise<boolean> {
  const src = normalizeUrl(url)
  if (!src || brokenAvatarUrls.has(src)) return Promise.resolve(false)
  if (isAvatarDecoded(src)) return Promise.resolve(true)
  if (typeof Image === 'undefined') return Promise.resolve(true)

  const existing = pendingDecodes.get(src)
  if (existing) return existing

  const promise = new Promise<boolean>((resolve) => {
    const img = new Image()
    img.referrerPolicy = 'no-referrer'
    img.decoding = 'async'
    const finishOk = () => {
      pinWarmedImage(src, img)
      touchDecoded(src)
      resolve(true)
    }
    const finishErr = () => {
      if (warmedAvatars.get(src) === img) warmedAvatars.delete(src)
      resolve(false)
    }
    img.onload = () => {
      if (typeof img.decode === 'function') {
        void img.decode().then(finishOk, finishOk)
      } else {
        finishOk()
      }
    }
    img.onerror = finishErr
    img.src = src
    if (img.complete && img.naturalWidth > 0) {
      if (typeof img.decode === 'function') {
        void img.decode().then(finishOk, finishOk)
      } else {
        finishOk()
      }
    }
  }).finally(() => {
    if (pendingDecodes.get(src) === promise) pendingDecodes.delete(src)
  })

  pendingDecodes.set(src, promise)
  return promise
}

export function resetAvatarCacheForTests() {
  warmedAvatars.clear()
  decodedAvatarUrls.clear()
  brokenAvatarUrls.clear()
  pendingDecodes.clear()
  brokenAvatarVersion.value++
}

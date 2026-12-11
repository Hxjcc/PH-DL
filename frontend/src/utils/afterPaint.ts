/**
 * Schedule work right after the browser paints the current frame.
 *
 * A single `requestAnimationFrame` fires before paint and can delay the visible frame;
 * chaining `requestAnimationFrame` -> `setTimeout(0)` lets the current frame commit first,
 * then executes deferred hydration or layout reads. In SSR / Node environments without
 * `requestAnimationFrame`, executes synchronously.
 */
export function scheduleAfterPaint(fn: () => void): () => void {
  if (typeof requestAnimationFrame !== 'function') {
    fn()
    return () => {}
  }
  let rafId = 0
  let timerId: ReturnType<typeof setTimeout> | null = null
  let cancelled = false
  rafId = requestAnimationFrame(() => {
    rafId = 0
    if (cancelled) return
    timerId = setTimeout(() => {
      timerId = null
      if (!cancelled) fn()
    }, 0)
  })
  return () => {
    cancelled = true
    if (rafId) {
      cancelAnimationFrame(rafId)
      rafId = 0
    }
    if (timerId !== null) {
      clearTimeout(timerId)
      timerId = null
    }
  }
}

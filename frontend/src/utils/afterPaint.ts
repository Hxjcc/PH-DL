/**
 * Whether the current viewport is below the `md` (768px) desktop breakpoint.
 *
 * Used to size initial progressive-render slices and `content-visibility: auto`
 * thresholds so wide desktop screens paint the entire above-the-fold grid on frame 0
 * (avoiding reload flashes where off-slice cards and the pagination footer pop in a
 * frame later), while narrow mobile screens stay fast on single-column lists.
 */
export function isCompactViewport(): boolean {
  if (typeof window === 'undefined' || typeof window.matchMedia !== 'function') {
    return false
  }
  return window.matchMedia('(max-width: 767px)').matches
}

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

export interface CalmFrameOptions {
  requiredFrames?: number
  minCalmMs?: number
  maxFrameMs?: number
  maxWaitMs?: number
}

/**
 * Wait until the compositor settles into consecutive calm frames (~60fps+) for at least
 * `minCalmMs` after a heavy mount so GPU tile rasterization, deferred sub-mounts, and
 * post-paint layout measurements finish behind an opaque splash before starting a reveal.
 */
export function waitForCalmFrames(options: CalmFrameOptions = {}): Promise<void> {
  if (typeof requestAnimationFrame !== 'function') return Promise.resolve()
  const requiredFrames = options.requiredFrames ?? 2
  const minCalmMs = options.minCalmMs ?? 80
  const maxFrameMs = options.maxFrameMs ?? 30
  const maxWaitMs = options.maxWaitMs ?? 360

  return new Promise((resolve) => {
    const start = typeof performance !== 'undefined' ? performance.now() : Date.now()
    let last = 0
    let calmCount = 0
    let calmStart = 0
    let rafId = 0
    let done = false

    const finish = () => {
      if (done) return
      done = true
      if (rafId) {
        cancelAnimationFrame(rafId)
        rafId = 0
      }
      clearTimeout(timer)
      resolve()
    }

    const timer = setTimeout(finish, maxWaitMs)

    const step = (now: number) => {
      if (done) return
      if (last === 0) {
        // First frame after mount carries the mount commit & initial GPU upload;
        // start counting calm frames from the frame after it.
        last = now
        rafId = requestAnimationFrame(step)
        return
      }
      const dt = now - last
      last = now
      if (dt <= maxFrameMs) {
        if (calmCount === 0) calmStart = now
        calmCount += 1
        if (calmCount >= requiredFrames && now - calmStart >= minCalmMs) {
          finish()
          return
        }
      } else {
        calmCount = 0
        calmStart = 0
      }
      const elapsed = (typeof performance !== 'undefined' ? performance.now() : Date.now()) - start
      if (elapsed >= maxWaitMs) {
        finish()
        return
      }
      rafId = requestAnimationFrame(step)
    }

    rafId = requestAnimationFrame(step)
  })
}

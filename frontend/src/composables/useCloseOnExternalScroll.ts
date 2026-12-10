import { onBeforeUnmount, watch, type Ref } from 'vue'
import { onViewDeactivated } from './useViewActivation'

export function useCloseOnExternalScroll(open: Ref<boolean>, thresholdPx = 4) {
  let active = false
  let startScrollY = 0
  let startScrollX = 0

  function isInsideFloatingContent(target: EventTarget | null): boolean {
    if (!(target instanceof Element)) return false
    return Boolean(target.closest('[data-reka-popper-content-wrapper]'))
  }

  function handleScroll(event: Event) {
    if (!open.value || isInsideFloatingContent(event.target)) return
    const target = event.target
    if (
      target === window ||
      target === document ||
      target === document.documentElement ||
      target === document.body
    ) {
      if (
        Math.abs(window.scrollY - startScrollY) < thresholdPx &&
        Math.abs(window.scrollX - startScrollX) < thresholdPx
      ) {
        return
      }
    }
    open.value = false
  }

  function detach() {
    if (!active || typeof window === 'undefined') return
    window.removeEventListener('scroll', handleScroll, true)
    active = false
  }

  function attach() {
    if (active || typeof window === 'undefined') return
    startScrollY = window.scrollY
    startScrollX = window.scrollX
    window.addEventListener('scroll', handleScroll, { capture: true, passive: true })
    active = true
  }

  watch(
    open,
    (isOpen) => {
      if (isOpen) attach()
      else detach()
    },
    { immediate: true }
  )

  onViewDeactivated(() => {
    open.value = false
    detach()
  })
  onBeforeUnmount(detach)
}

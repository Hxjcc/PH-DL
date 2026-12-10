import {
  inject,
  onActivated,
  onDeactivated,
  onMounted,
  watch,
  type ComputedRef,
  type InjectionKey,
} from 'vue'

export const VIEW_ACTIVE_KEY: InjectionKey<ComputedRef<boolean>> = Symbol('phdl-view-active')

export function onViewActivated(hook: () => unknown): void {
  const active = inject(VIEW_ACTIVE_KEY, null)
  if (!active) {
    onActivated(hook)
    return
  }
  onMounted(() => {
    if (active.value) hook()
  })
  watch(
    active,
    (now, prev) => {
      if (now && !prev) hook()
    },
    { flush: 'post' },
  )
}

export function onViewDeactivated(hook: () => unknown): void {
  const active = inject(VIEW_ACTIVE_KEY, null)
  if (!active) {
    onDeactivated(hook)
    return
  }
  watch(
    active,
    (now, prev) => {
      if (!now && prev) hook()
    },
    { flush: 'post' },
  )
}

<script setup lang="ts">
import { computed, defineComponent, h, markRaw, provide, ref, shallowRef, watch, type Component, type PropType } from 'vue'
import { VIEW_ACTIVE_KEY } from '../composables/useViewActivation'

interface CachedViewEntry {
  key: string
  component: Component
}

const props = defineProps<{
  component: Component | undefined
  routeKey: string
}>()

const visited = shallowRef<CachedViewEntry[]>([])

watch(
  [() => props.routeKey, () => props.component],
  ([key, comp]) => {
    if (!key || !comp) return
    const raw = markRaw(comp)
    const idx = visited.value.findIndex((item) => item.key === key)
    if (idx < 0) {
      visited.value = [...visited.value, { key, component: raw }]
    } else if (visited.value[idx].component !== raw) {
      const next = visited.value.slice()
      next[idx] = { key, component: raw }
      visited.value = next
    }
  },
  { immediate: true },
)

const WorkspaceViewPane = defineComponent({
  name: 'WorkspaceViewPane',
  props: {
    active: { type: Boolean, required: true },
    component: { type: Object as PropType<Component>, required: true },
  },
  setup(paneProps) {
    provide(VIEW_ACTIVE_KEY, computed(() => paneProps.active))
    const paneEl = ref<HTMLElement | null>(null)
    watch(
      () => paneProps.active,
      (active) => {
        if (active || typeof document === 'undefined') return
        const focused = document.activeElement
        if (focused instanceof HTMLElement && paneEl.value?.contains(focused)) {
          focused.blur()
        }
      },
    )
    return () =>
      h(
        'div',
        {
          ref: paneEl,
          class: ['spa-view', !paneProps.active && 'spa-view-inactive'],
          'aria-hidden': !paneProps.active ? 'true' : undefined,
        },
        [h(paneProps.component)],
      )
  },
})
</script>

<template>
  <div class="relative min-h-0">
    <WorkspaceViewPane
      v-for="entry in visited"
      :key="entry.key"
      :active="entry.key === routeKey"
      :component="entry.component"
    />
  </div>
</template>

<style scoped>
.spa-view {
  contain: layout style;
}

/*
 * Keep `inert` and `pointer-events` off `.spa-view-inactive`: both are inherited properties
 * whose toggle forces Blink to invalidate and recalculate styles across every descendant
 * (1000+ nodes on HistoryView), defeating `content-visibility: hidden` caching.
 * `content-visibility: hidden` (and the `display: none` fallback) natively prevents paint,
 * hit-testing, focus traversal, and accessibility exposure on skipped subtrees.
 * Positioning inactive panes out of flow at `top: 0; left: 0; right: 0` also preserves their
 * block width while eliminating vertical layout shifts between sibling panes.
 */
.spa-view-inactive {
  content-visibility: hidden;
  position: absolute;
  top: 0;
  left: 0;
  right: 0;
  height: 0;
  overflow: hidden;
}

@supports not (content-visibility: hidden) {
  .spa-view-inactive {
    display: none;
  }
}
</style>

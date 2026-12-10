<script setup lang="ts">
import { computed, defineComponent, h, markRaw, provide, shallowRef, watch, type Component, type PropType } from 'vue'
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
    return () =>
      h(
        'div',
        {
          class: ['spa-view', !paneProps.active && 'spa-view-inactive'],
          'aria-hidden': !paneProps.active ? 'true' : undefined,
          inert: !paneProps.active,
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

.spa-view-inactive {
  content-visibility: hidden;
  pointer-events: none;
}

@supports not (content-visibility: hidden) {
  .spa-view-inactive {
    display: none;
  }
}
</style>

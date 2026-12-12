<script setup lang="ts" generic="T extends string | number | null | undefined">
import { computed, nextTick, onBeforeUnmount, ref, watch } from 'vue'
import {
  PopoverRoot,
  PopoverTrigger,
  PopoverPortal,
  PopoverContent,
} from 'reka-ui'
import type { ClassValue } from 'clsx'
import { Check, ChevronsUpDown } from 'lucide-vue-next'
import { cn } from '../../lib/utils'
import { useRipple } from '../../composables/useRipple'
import { useCloseOnExternalScroll } from '../../composables/useCloseOnExternalScroll'

defineOptions({ inheritAttrs: false })

const EMPTY_SENTINEL = '__SHADCN_EMPTY__'
const VIRTUALIZE_THRESHOLD = 40
const VIRTUAL_OVERSCAN = 6
const LISTBOX_MAX_HEIGHT = 280

type EncodedValue = T extends string | number ? `${T}` : ''

const props = withDefaults(defineProps<{
  modelValue?: string | number | null
  options?: readonly { label: string; value: T }[]
  placeholder?: string
  disabled?: boolean
  class?: ClassValue
}>(), {
  modelValue: '',
  options: () => [],
  placeholder: '请选择',
  disabled: false,
  class: '',
})

const emit = defineEmits<{
  'update:modelValue': [value: EncodedValue]
  change: [value: EncodedValue]
  'option-hover': [value: EncodedValue]
  'open-change': [open: boolean]
}>()

const open = ref(false)
const listboxRef = ref<HTMLElement | null>(null)
const highlightedIndex = ref(-1)
const scrollTop = ref(0)
let lastPointerType = 'mouse'
let typeaheadQuery = ''
let typeaheadTimer: ReturnType<typeof setTimeout> | null = null

useCloseOnExternalScroll(open)
const { ripples, handlePointerDown } = useRipple(() => props.disabled)

const normalizedOptions = computed(() =>
  props.options.map((option) => ({
    label: option.label,
    raw: option.value,
    encoded:
      option.value === '' || option.value === null || option.value === undefined
        ? EMPTY_SENTINEL
        : String(option.value),
  }))
)

const optionIndexByEncoded = computed(() => {
  const map = new Map<string, number>()
  const opts = normalizedOptions.value
  for (let i = 0; i < opts.length; i += 1) {
    if (!map.has(opts[i].encoded)) map.set(opts[i].encoded, i)
  }
  return map
})

const encodedValue = computed(() => {
  if (props.modelValue === '' || props.modelValue === null || props.modelValue === undefined) {
    return optionIndexByEncoded.value.has(EMPTY_SENTINEL) ? EMPTY_SENTINEL : undefined
  }
  return String(props.modelValue)
})

const selectedIndex = computed(() =>
  encodedValue.value === undefined ? -1 : (optionIndexByEncoded.value.get(encodedValue.value) ?? -1)
)

const selectedLabel = computed(() =>
  selectedIndex.value >= 0 ? normalizedOptions.value[selectedIndex.value].label : props.placeholder
)

const triggerClass = computed(() =>
  cn(
    'group relative flex h-10 sm:h-9 w-full overflow-hidden select-none touch-manipulation items-center justify-between gap-2 whitespace-nowrap rounded-lg border border-input bg-card px-3 py-1 text-sm text-foreground shadow-xs transition-[border-color,box-shadow,background-color] duration-150 hover:border-foreground/20 focus-visible:outline-none focus-visible:border-foreground/35 focus-visible:ring-[3px] focus-visible:ring-foreground/10 disabled:cursor-not-allowed disabled:opacity-50 cursor-pointer data-[state=open]:border-brand/35 data-[state=open]:ring-[3px] data-[state=open]:ring-brand/10',
    props.class
  )
)

const isCompact = computed(() =>
  /(?:^|\s)text-(?:xs|\[(?:10|11|12)px\])(?:\s|$)/.test(triggerClass.value)
)

const isVirtualized = computed(() => normalizedOptions.value.length > VIRTUALIZE_THRESHOLD)
const virtualRowHeight = computed(() => (isCompact.value ? 32 : 36))

const virtualRange = computed(() => {
  const total = normalizedOptions.value.length
  if (!isVirtualized.value) {
    return { start: 0, end: total, offsetY: 0, totalHeight: 0 }
  }
  const rowH = virtualRowHeight.value
  const totalHeight = total * rowH
  const maxScroll = Math.max(0, totalHeight - LISTBOX_MAX_HEIGHT)
  const clampedScroll = Math.max(0, Math.min(scrollTop.value, maxScroll))
  const visibleCount = Math.ceil(LISTBOX_MAX_HEIGHT / rowH)
  const rawStart = Math.floor(clampedScroll / rowH)
  const start = Math.max(0, rawStart - VIRTUAL_OVERSCAN)
  const end = Math.min(total, rawStart + visibleCount + VIRTUAL_OVERSCAN)
  return {
    start,
    end,
    offsetY: start * rowH,
    totalHeight,
  }
})

const renderedOptions = computed(() => {
  const opts = normalizedOptions.value
  if (!isVirtualized.value) {
    return opts.map((option, index) => ({ option, index }))
  }
  const { start, end } = virtualRange.value
  const slice: { option: (typeof opts)[number]; index: number }[] = []
  for (let i = start; i < end; i += 1) {
    slice.push({ option: opts[i], index: i })
  }
  return slice
})

const optionItemClass = computed(() =>
  cn(
    'relative flex w-full cursor-pointer select-none touch-manipulation items-center rounded-sm text-left outline-none transition-colors duration-100 data-[highlighted]:bg-accent data-[highlighted]:text-accent-foreground data-[state=checked]:bg-brand/10 data-[state=checked]:font-medium data-[state=checked]:text-brand',
    isVirtualized.value
      ? isCompact.value
        ? 'h-8 pl-2.5 sm:pl-2 pr-6 text-xs'
        : 'h-9 pl-2.5 pr-7 text-sm'
      : isCompact.value
        ? 'py-2 sm:py-1.5 pl-2.5 sm:pl-2 pr-6 text-xs'
        : 'py-2 sm:py-1.5 pl-2.5 pr-7 text-sm'
  )
)

const contentWidthClass = computed(() =>
  isVirtualized.value
    ? 'w-[min(max(var(--reka-popover-trigger-width),13rem),var(--reka-popover-content-available-width))]'
    : 'min-w-[var(--reka-popover-trigger-width)] max-w-[var(--reka-popover-content-available-width)]'
)

function clearTypeahead() {
  typeaheadQuery = ''
  if (typeaheadTimer !== null) {
    clearTimeout(typeaheadTimer)
    typeaheadTimer = null
  }
}

function handleOpenChange(nextOpen: boolean) {
  if (props.disabled && nextOpen) return
  open.value = nextOpen
}

function scrollIndexIntoView(index: number, center = false) {
  const el = listboxRef.value
  if (!el || index < 0) return
  if (isVirtualized.value) {
    const rowH = virtualRowHeight.value
    const viewH = el.clientHeight || LISTBOX_MAX_HEIGHT
    const itemTop = index * rowH
    const itemBottom = itemTop + rowH
    let nextScroll = el.scrollTop
    if (center) {
      nextScroll = Math.max(0, itemTop - Math.max(0, (viewH - rowH) / 2))
    } else if (itemTop < el.scrollTop) {
      nextScroll = itemTop
    } else if (itemBottom > el.scrollTop + viewH) {
      nextScroll = itemBottom - viewH
    }
    const maxScroll = Math.max(0, normalizedOptions.value.length * rowH - viewH)
    nextScroll = Math.max(0, Math.min(nextScroll, maxScroll))
    if (Math.abs(el.scrollTop - nextScroll) >= 1) {
      el.scrollTop = nextScroll
    }
    scrollTop.value = nextScroll
    return
  }
  const items = el.querySelectorAll<HTMLElement>('[role="option"]')
  items[index]?.scrollIntoView?.({ block: center ? 'center' : 'nearest' })
}

watch(
  () => props.disabled,
  (isDisabled) => {
    if (isDisabled && open.value) open.value = false
  }
)

watch(open, async (val) => {
  emit('open-change', val)
  clearTypeahead()
  if (!val) return
  const initialIndex = selectedIndex.value >= 0 ? selectedIndex.value : normalizedOptions.value.length > 0 ? 0 : -1
  highlightedIndex.value = lastPointerType === 'touch' ? -1 : initialIndex
  if (isVirtualized.value) {
    const rowH = virtualRowHeight.value
    const targetTop =
      selectedIndex.value >= 0
        ? Math.max(0, selectedIndex.value * rowH - (LISTBOX_MAX_HEIGHT - rowH) / 2)
        : 0
    scrollTop.value = targetTop
    await nextTick()
    scrollIndexIntoView(selectedIndex.value >= 0 ? selectedIndex.value : 0, selectedIndex.value >= 0)
  } else if (selectedIndex.value >= 0) {
    await nextTick()
    scrollIndexIntoView(selectedIndex.value, false)
  }
})

function selectOption(encoded: string) {
  const next = (encoded === EMPTY_SENTINEL ? '' : encoded) as EncodedValue
  open.value = false
  if (encoded !== encodedValue.value) {
    emit('update:modelValue', next)
    emit('change', next)
  }
}

function handleTriggerPointerDown(event: PointerEvent) {
  lastPointerType = event.pointerType || 'mouse'
  handlePointerDown(event)
}

function handleTriggerKeyDown(event: KeyboardEvent) {
  if (props.disabled) return
  lastPointerType = 'keyboard'
  if (event.key === 'ArrowDown' || event.key === 'ArrowUp' || event.key === 'Enter' || event.key === ' ') {
    if (!open.value) {
      event.preventDefault()
      open.value = true
    }
  }
}

function handleListboxKeyDown(event: KeyboardEvent) {
  const total = normalizedOptions.value.length
  if (total === 0) return

  if (event.key === 'ArrowDown') {
    event.preventDefault()
    const next = highlightedIndex.value < 0 ? 0 : (highlightedIndex.value + 1) % total
    highlightedIndex.value = next
    scrollIndexIntoView(next)
    return
  }
  if (event.key === 'ArrowUp') {
    event.preventDefault()
    const next = highlightedIndex.value <= 0 ? total - 1 : highlightedIndex.value - 1
    highlightedIndex.value = next
    scrollIndexIntoView(next)
    return
  }
  if (event.key === 'Home') {
    event.preventDefault()
    highlightedIndex.value = 0
    scrollIndexIntoView(0)
    return
  }
  if (event.key === 'End') {
    event.preventDefault()
    highlightedIndex.value = total - 1
    scrollIndexIntoView(total - 1)
    return
  }
  if (event.key === 'Enter' || event.key === ' ') {
    event.preventDefault()
    const idx = highlightedIndex.value >= 0 ? highlightedIndex.value : selectedIndex.value
    const opt = normalizedOptions.value[idx]
    if (opt) selectOption(opt.encoded)
    return
  }
  if (!event.ctrlKey && !event.metaKey && !event.altKey && event.key.length === 1) {
    typeaheadQuery += event.key.toLowerCase()
    if (typeaheadTimer !== null) clearTimeout(typeaheadTimer)
    typeaheadTimer = setTimeout(() => {
      typeaheadQuery = ''
      typeaheadTimer = null
    }, 500)
    const opts = normalizedOptions.value
    const startIdx = Math.max(0, highlightedIndex.value)
    for (let offset = 0; offset < total; offset += 1) {
      const idx = (startIdx + offset) % total
      if (opts[idx].label.toLowerCase().startsWith(typeaheadQuery)) {
        highlightedIndex.value = idx
        scrollIndexIntoView(idx)
        break
      }
    }
  }
}

function handleListScroll(event: Event) {
  if (!isVirtualized.value) return
  const nextTop = (event.currentTarget as HTMLElement | null)?.scrollTop ?? 0
  if (Math.abs(nextTop - scrollTop.value) >= 1) {
    scrollTop.value = nextTop
  }
}

function handleOptionPointerEnter(index: number, encoded: string, event: PointerEvent) {
  if (event.pointerType === 'touch') return
  highlightedIndex.value = index
  emit('option-hover', (encoded === EMPTY_SENTINEL ? '' : encoded) as EncodedValue)
}

function handleOpenAutoFocus(event: Event) {
  event.preventDefault()
  listboxRef.value?.focus({ preventScroll: true })
}

function handleCloseAutoFocus(event: Event) {
  if (lastPointerType === 'touch') {
    event.preventDefault()
  }
}

onBeforeUnmount(clearTypeahead)
</script>

<template>
  <PopoverRoot :open="open" @update:open="handleOpenChange">
    <PopoverTrigger as-child>
      <button
        type="button"
        role="combobox"
        aria-haspopup="listbox"
        :aria-expanded="open"
        :disabled="disabled"
        :data-placeholder="selectedIndex < 0 ? '' : undefined"
        v-bind="$attrs"
        :class="triggerClass"
        @pointerdown="handleTriggerPointerDown"
        @keydown="handleTriggerKeyDown"
      >
        <span
          v-for="r in ripples"
          :key="r.id"
          class="btn-ripple-circle"
          :style="{ left: `${r.x}px`, top: `${r.y}px`, width: `${r.size}px`, height: `${r.size}px`, backgroundColor: 'rgba(128, 128, 128, 0.14)' }"
        />
        <span class="select-trigger-label relative truncate">{{ selectedLabel }}</span>
        <ChevronsUpDown
          class="h-3.5 w-3.5 shrink-0 opacity-50 transition-[transform,color] duration-200 ease-[cubic-bezier(0.22,1,0.36,1)] group-data-[state=open]:rotate-180 group-data-[state=open]:text-brand"
        />
      </button>
    </PopoverTrigger>

    <PopoverPortal>
      <PopoverContent
        align="start"
        :side-offset="5"
        :hide-when-detached="true"
        :collision-padding="{ top: 64, right: 8, bottom: 72, left: 8 }"
        @open-auto-focus="handleOpenAutoFocus"
        @close-auto-focus="handleCloseAutoFocus"
        :class="
          cn(
            'select-content z-[60] max-h-72 overflow-hidden rounded-lg border border-border bg-popover p-1 text-popover-foreground shadow-lg outline-none data-[state=open]:animate-select-in data-[state=closed]:animate-select-out data-[state=closed]:pointer-events-none',
            contentWidthClass
          )
        "
      >
        <div
          ref="listboxRef"
          role="listbox"
          tabindex="-1"
          class="max-h-[280px] overflow-y-auto overscroll-contain outline-none"
          @scroll.passive="handleListScroll"
          @keydown="handleListboxKeyDown"
        >
          <div
            v-if="isVirtualized"
            class="relative w-full"
            :style="{ height: `${virtualRange.totalHeight}px` }"
          >
            <div
              class="absolute inset-x-0 top-0"
              :style="{ transform: `translate3d(0, ${virtualRange.offsetY}px, 0)` }"
            >
              <button
                v-for="item in renderedOptions"
                :key="item.option.encoded"
                type="button"
                role="option"
                :aria-selected="item.option.encoded === encodedValue"
                :data-state="item.option.encoded === encodedValue ? 'checked' : 'unchecked'"
                :data-highlighted="item.index === highlightedIndex ? '' : undefined"
                :class="optionItemClass"
                @pointerenter="handleOptionPointerEnter(item.index, item.option.encoded, $event)"
                @click="selectOption(item.option.encoded)"
              >
                <span class="min-w-0 truncate">{{ item.option.label }}</span>
                <span
                  :class="
                    cn(
                      'absolute flex h-3.5 w-3.5 items-center justify-center',
                      isCompact ? 'right-1.5' : 'right-2'
                    )
                  "
                >
                  <Check
                    v-if="item.option.encoded === encodedValue"
                    :class="cn('animate-check-in text-brand', isCompact ? 'h-3 w-3' : 'h-3.5 w-3.5')"
                  />
                </span>
              </button>
            </div>
          </div>

          <template v-else>
            <button
              v-for="item in renderedOptions"
              :key="item.option.encoded"
              type="button"
              role="option"
              :aria-selected="item.option.encoded === encodedValue"
              :data-state="item.option.encoded === encodedValue ? 'checked' : 'unchecked'"
              :data-highlighted="item.index === highlightedIndex ? '' : undefined"
              :class="optionItemClass"
              @pointerenter="handleOptionPointerEnter(item.index, item.option.encoded, $event)"
              @click="selectOption(item.option.encoded)"
            >
              <span class="min-w-0 truncate">{{ item.option.label }}</span>
              <span
                :class="
                  cn(
                    'absolute flex h-3.5 w-3.5 items-center justify-center',
                    isCompact ? 'right-1.5' : 'right-2'
                  )
                "
              >
                <Check
                  v-if="item.option.encoded === encodedValue"
                  :class="cn('animate-check-in text-brand', isCompact ? 'h-3 w-3' : 'h-3.5 w-3.5')"
                />
              </span>
            </button>
          </template>
        </div>
      </PopoverContent>
    </PopoverPortal>
  </PopoverRoot>
</template>

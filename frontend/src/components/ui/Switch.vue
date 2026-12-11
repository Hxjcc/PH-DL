<script setup lang="ts">
import { SwitchRoot, SwitchThumb } from 'reka-ui'
import type { ClassValue } from 'clsx'
import { cn } from '../../lib/utils'

const props = withDefaults(defineProps<{
  modelValue?: boolean
  disabled?: boolean
  class?: ClassValue
}>(), {
  modelValue: false,
  disabled: false,
  class: '',
})

const emit = defineEmits<{ 'update:modelValue': [value: boolean] }>()
</script>

<template>
  <SwitchRoot
    :model-value="modelValue"
    :disabled="disabled"
    :class="
      cn(
        'group peer inline-flex h-5 w-9 shrink-0 cursor-pointer items-center rounded-full border border-transparent p-[1px] transition-[background-color,border-color,transform] duration-200 ease-[cubic-bezier(0.22,1,0.36,1)] active:scale-95 focus-visible:outline-none focus-visible:ring-[3px] focus-visible:ring-foreground/15 disabled:cursor-not-allowed disabled:opacity-50 data-[state=checked]:bg-primary data-[state=unchecked]:bg-zinc-200 data-[state=unchecked]:border-border/80 dark:data-[state=unchecked]:bg-zinc-800',
        props.class
      )
    "
    @update:model-value="emit('update:modelValue', $event)"
  >
    <SwitchThumb
      class="pointer-events-none block h-4 w-4 rounded-full bg-clip-padding shadow-[0_1px_2px_rgba(0,0,0,0.16)] transition-transform duration-200 ease-[cubic-bezier(0.22,1,0.36,1)] data-[state=checked]:translate-x-4 data-[state=unchecked]:translate-x-0 data-[state=checked]:bg-primary-foreground data-[state=unchecked]:bg-white dark:data-[state=unchecked]:bg-zinc-300 group-active:scale-90"
    />
  </SwitchRoot>
</template>

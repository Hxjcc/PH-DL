<script setup lang="ts">
import {
  DialogRoot,
  DialogPortal,
  DialogOverlay,
  DialogContent,
  DialogTitle,
  DialogDescription,
  DialogClose,
} from 'reka-ui'
import { X } from 'lucide-vue-next'
import type { ClassValue } from 'clsx'
import { cn } from '../../lib/utils'

const props = withDefaults(defineProps<{
  open?: boolean
  title?: string
  description?: string
  class?: ClassValue
}>(), {
  open: false,
  title: '',
  description: '',
  class: '',
})

const emit = defineEmits<{ 'update:open': [open: boolean]; close: []; 'open-auto-focus': [event: Event] }>()

function onOpenChange(val: boolean) {
  emit('update:open', val)
  if (!val) emit('close')
}
</script>

<template>
  <DialogRoot :open="open" @update:open="onOpenChange">
    <DialogPortal>
      <DialogOverlay
        class="fixed inset-0 z-50 bg-black/45 dark:bg-black/65 backdrop-blur-[3px] animate-overlay-in"
      />
      <DialogContent
        @open-auto-focus="emit('open-auto-focus', $event)"
        :class="
          cn(
            'fixed inset-0 m-auto h-fit z-50 w-[calc(100vw-1.5rem)] max-w-lg max-h-[calc(100dvh-1.5rem-env(safe-area-inset-top,0px)-env(safe-area-inset-bottom,0px))] overflow-y-auto overscroll-contain rounded-2xl border border-border bg-card p-4 pb-[max(1rem,env(safe-area-inset-bottom,0px))] sm:p-6 text-card-foreground shadow-xl outline-none animate-dialog-in',
            props.class
          )
        "
      >
        <div v-if="title || description" class="space-y-1 pr-7 mb-3.5 sm:mb-4">
          <DialogTitle v-if="title" class="text-base font-semibold tracking-tight text-foreground leading-snug">
            {{ title }}
          </DialogTitle>
          <DialogDescription v-if="description" class="text-xs text-muted-foreground">
            {{ description }}
          </DialogDescription>
        </div>

        <slot />

        <div v-if="$slots.footer" class="mt-4 sm:mt-5 flex flex-wrap items-center justify-end gap-2">
          <slot name="footer" />
        </div>

        <DialogClose
          class="absolute right-2.5 top-2.5 sm:right-3 sm:top-3 inline-flex h-8 w-8 items-center justify-center rounded-lg text-muted-foreground transition-colors hover:bg-accent hover:text-foreground focus:outline-none focus:ring-1 focus:ring-ring cursor-pointer"
          aria-label="关闭"
        >
          <X class="h-4 w-4" />
        </DialogClose>
      </DialogContent>
    </DialogPortal>
  </DialogRoot>
</template>

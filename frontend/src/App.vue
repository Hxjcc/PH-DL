<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import { useRoute } from 'vue-router'
import { ConfigProvider } from 'reka-ui'
import { Toaster } from 'vue-sonner'
import 'vue-sonner/style.css'
import AppLayout from './layouts/AppLayout.vue'
import { useTheme } from './composables/useTheme'
import { scheduleAfterPaint } from './utils/afterPaint'
import AuthTransition from './components/AuthTransition.vue'
import WorkspaceViewHost from './components/WorkspaceViewHost.vue'

const route = useRoute()
const { theme } = useTheme()
const isPublic = computed(() => Boolean(route.meta.public))

const mobileMedia = typeof window !== 'undefined' ? window.matchMedia?.('(max-width: 767px)') : undefined
const isMobile = ref(mobileMedia?.matches ?? false)
const toasterReady = ref(false)
let cancelToasterMount: (() => void) | null = null
function syncMobile() {
  isMobile.value = mobileMedia?.matches ?? false
}
onMounted(() => {
  syncMobile()
  mobileMedia?.addEventListener('change', syncMobile)
  cancelToasterMount = scheduleAfterPaint(() => {
    cancelToasterMount = null
    toasterReady.value = true
  })
})
onBeforeUnmount(() => {
  cancelToasterMount?.()
  cancelToasterMount = null
  mobileMedia?.removeEventListener('change', syncMobile)
})
</script>

<template>
  <ConfigProvider :scroll-body="false" locale="zh-CN">
    <RouterView v-if="isPublic" />
    <AppLayout v-else>
      <RouterView v-slot="{ Component, route: matchedRoute }">
        <WorkspaceViewHost :component="Component" :route-key="String(matchedRoute.name || matchedRoute.path)" />
      </RouterView>
    </AppLayout>
    <AuthTransition />
    <Toaster
      v-if="toasterReady"
      dir="ltr"
      :position="isMobile ? 'top-center' : 'bottom-right'"
      :offset="isMobile ? 'calc(3.75rem + env(safe-area-inset-top, 0px))' : undefined"
      :theme="theme"
      :toast-options="{
        style: {
          borderRadius: '14px',
          border: '1px solid var(--border)',
          background: 'var(--popover)',
          color: 'var(--popover-foreground)',
          fontSize: '13px',
        },
      }"
    />
  </ConfigProvider>
</template>

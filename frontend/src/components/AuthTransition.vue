<script setup lang="ts">
import { computed } from 'vue'
import { useAuthTransition } from '../composables/useAuthTransition'
import BrandMark from './BrandMark.vue'
import Spinner from './ui/Spinner.vue'

const { authTransition } = useAuthTransition()
const message = computed(() => {
  if (authTransition.kind === 'entry') return { heading: 'PH-DL', detail: '正在进入工作台' }
  if (authTransition.kind === 'login') return { heading: '登录成功', detail: '正在进入 PH-DL' }
  return {
    heading: authTransition.phase === 'cover' ? '正在退出登录' : '已退出登录',
    detail: '正在返回登录页面',
  }
})
</script>

<template>
  <Teleport to="body">
    <div v-if="authTransition.visible" :class="['auth-cover', `auth-cover-${authTransition.phase}`]" role="status" aria-live="polite">
      <div class="auth-cover-backdrop" aria-hidden="true" />
      <div class="auth-cover-mist" aria-hidden="true" />
      <div class="auth-cover-inner flex flex-col items-center gap-4 text-center">
        <BrandMark class="w-14 h-14" />
        <div class="text-lg font-semibold tracking-tight">{{ message.heading }}</div>
        <div class="flex items-center justify-center gap-2 text-sm text-muted-foreground leading-none">
          <Spinner class="w-4 h-4 shrink-0" />
          <span>{{ message.detail }}</span>
        </div>
      </div>
    </div>
  </Teleport>
</template>

<style scoped>
.auth-cover {
  position: fixed;
  inset: 0;
  z-index: 200;
  display: grid;
  place-items: center;
  overflow: hidden;
  contain: strict;
  isolation: isolate;
  color: var(--foreground);
  --cover-bg: var(--background);
  --cover-bg-36: color-mix(in srgb, var(--background) 36%, transparent);
  --cover-bg-76: color-mix(in srgb, var(--background) 76%, transparent);
  --cover-bg-96: color-mix(in srgb, var(--background) 96%, transparent);
}
.auth-cover-reveal {
  pointer-events: none;
}
.auth-cover-backdrop {
  position: absolute;
  inset: 0;
  pointer-events: none;
  background: var(--cover-bg);
  will-change: opacity;
}
.auth-cover-mist {
  position: absolute;
  inset: -12%;
  pointer-events: none;
  transform-origin: 50% 50%;
  transform: translate3d(0, 0, 0);
  will-change: transform, opacity;
  background: radial-gradient(
    ellipse 50% 50% at 50% 50%,
    transparent 0%,
    transparent 16%,
    var(--cover-bg-36) 30%,
    var(--cover-bg-76) 48%,
    var(--cover-bg-96) 64%,
    var(--cover-bg) 78%
  );
}
.auth-cover-inner {
  position: relative;
  z-index: 1;
  transform-origin: 50% 50%;
  transform: translate3d(0, 0, 0);
  will-change: transform, opacity;
}
@media (prefers-reduced-motion: no-preference) {
  .auth-cover-cover .auth-cover-backdrop {
    animation: auth-backdrop-in 240ms cubic-bezier(0.22, 1, 0.36, 1) both;
  }
  .auth-cover-cover .auth-cover-mist {
    animation: auth-mist-in 260ms cubic-bezier(0.22, 1, 0.36, 1) both;
  }
  .auth-cover-cover .auth-cover-inner {
    animation: auth-inner-in 240ms cubic-bezier(0.22, 1, 0.36, 1) both;
  }
  .auth-cover-reveal .auth-cover-backdrop {
    animation: auth-backdrop-out 300ms cubic-bezier(0.32, 0, 0.2, 1) both;
  }
  .auth-cover-reveal .auth-cover-mist {
    animation:
      auth-mist-expand 680ms cubic-bezier(0.22, 0.08, 0.16, 1) both,
      auth-mist-fade 440ms cubic-bezier(0.4, 0, 0.2, 1) 240ms both;
  }
  .auth-cover-reveal .auth-cover-inner {
    animation: auth-inner-out 240ms cubic-bezier(0.22, 1, 0.36, 1) both;
  }
}
@keyframes auth-backdrop-in {
  from { opacity: 0; }
  to { opacity: 1; }
}
@keyframes auth-mist-in {
  from { opacity: 0; transform: scale3d(2.2, 2.2, 1); }
  to { opacity: 1; transform: scale3d(1, 1, 1); }
}
@keyframes auth-inner-in {
  from { opacity: 0; transform: scale3d(0.95, 0.95, 1); }
  to { opacity: 1; transform: scale3d(1, 1, 1); }
}
@keyframes auth-backdrop-out {
  from { opacity: 1; }
  to { opacity: 0; }
}
@keyframes auth-mist-expand {
  from { transform: scale3d(1, 1, 1); }
  to { transform: scale3d(3.6, 3.6, 1); }
}
@media (max-width: 767px) {
  @keyframes auth-mist-expand {
    from { transform: scale3d(1, 1, 1); }
    to { transform: scale3d(3.2, 3.2, 1); }
  }
}
@keyframes auth-mist-fade {
  from { opacity: 1; }
  to { opacity: 0; }
}
@keyframes auth-inner-out {
  from { opacity: 1; transform: scale3d(1, 1, 1); }
  to { opacity: 0; transform: scale3d(0.965, 0.965, 1); }
}
</style>

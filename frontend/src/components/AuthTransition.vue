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
.auth-cover-backdrop,
.auth-cover-mist {
  position: absolute;
  inset: 0;
  pointer-events: none;
}
.auth-cover-backdrop {
  background: var(--cover-bg);
}
.auth-cover-mist {
  transform-origin: 50% 50%;
  background: radial-gradient(
    ellipse 50% 50% at 50% 50%,
    transparent 0%,
    transparent 10%,
    var(--cover-bg-36) 24%,
    var(--cover-bg-76) 42%,
    var(--cover-bg-96) 58%,
    var(--cover-bg) 72%
  );
}
.auth-cover-inner {
  position: relative;
  z-index: 1;
  transform-origin: 50% 50%;
}
.auth-cover-cover .auth-cover-backdrop,
.auth-cover-reveal .auth-cover-backdrop {
  will-change: opacity;
}
.auth-cover-cover .auth-cover-mist,
.auth-cover-cover .auth-cover-inner,
.auth-cover-reveal .auth-cover-mist,
.auth-cover-reveal .auth-cover-inner {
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
    animation: auth-backdrop-out 280ms cubic-bezier(0.32, 0, 0.2, 1) 40ms both;
  }
  .auth-cover-reveal .auth-cover-mist {
    animation:
      auth-mist-expand 720ms cubic-bezier(0.26, 0.04, 0.16, 1) 60ms both,
      auth-mist-fade 460ms cubic-bezier(0.4, 0, 0.2, 1) 320ms both;
  }
  .auth-cover-reveal .auth-cover-inner {
    animation: auth-inner-out 260ms cubic-bezier(0.22, 1, 0.36, 1) both;
  }
}
@keyframes auth-backdrop-in {
  from { opacity: 0; }
  to { opacity: 1; }
}
@keyframes auth-mist-in {
  from { opacity: 0; transform: scale3d(2.6, 2.6, 1); }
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
  to { transform: scale3d(8.2, 8.2, 1); }
}
@media (max-width: 767px) {
  @keyframes auth-mist-expand {
    from { transform: scale3d(1, 1, 1); }
    to { transform: scale3d(4.6, 4.6, 1); }
  }
}
@keyframes auth-mist-fade {
  from { opacity: 1; }
  to { opacity: 0; }
}
@keyframes auth-inner-out {
  from { opacity: 1; transform: scale3d(1, 1, 1); }
  to { opacity: 0; transform: scale3d(1.06, 1.06, 1); }
}
</style>

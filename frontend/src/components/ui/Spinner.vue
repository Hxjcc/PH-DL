<script setup lang="ts">
// Pure CSS border-ring compositor spinner for smooth rotation under main-thread load.
defineProps<{ paused?: boolean }>()
</script>

<template>
  <span :class="['smooth-spinner', paused && 'smooth-spinner-paused']" aria-hidden="true" />
</template>

<style scoped>
.smooth-spinner {
  display: inline-block;
  box-sizing: border-box;
  border-radius: 9999px;
  border: 2px solid color-mix(in srgb, currentColor 22%, transparent);
  border-top-color: currentColor;
  contain: strict;
  will-change: transform;
  transform: translate3d(0, 0, 0);
  backface-visibility: hidden;
}
.smooth-spinner-paused {
  animation: none !important;
  will-change: auto;
}
@media (prefers-reduced-motion: no-preference) {
  .smooth-spinner {
    animation: smooth-spin 850ms linear infinite;
  }
}
@keyframes smooth-spin {
  from {
    transform: translate3d(0, 0, 0) rotate(0deg);
  }
  to {
    transform: translate3d(0, 0, 0) rotate(360deg);
  }
}
</style>

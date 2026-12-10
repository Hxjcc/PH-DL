<script setup lang="ts">
// Rendering is handled by the SVG template.
</script>

<template>
  <svg class="smooth-spinner" viewBox="0 0 24 24" fill="none" aria-hidden="true">
    <circle cx="12" cy="12" r="9" stroke="currentColor" stroke-width="1.8" opacity="0.16" />
    <circle cx="12" cy="12" r="9" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-dasharray="38 19" />
  </svg>
</template>

<style scoped>
.smooth-spinner {
  display: block;
  contain: strict;
  will-change: transform;
  transform: translate3d(0, 0, 0);
  backface-visibility: hidden;
  shape-rendering: geometricPrecision;
  transform-origin: center;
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

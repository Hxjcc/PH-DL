import { defineConfig, type Plugin } from 'vite'
import vue from '@vitejs/plugin-vue'
import tailwindcss from '@tailwindcss/vite'

function nonBlockingEntryCss(): Plugin {
  return {
    name: 'phdl-non-blocking-entry-css',
    apply: 'build',
    enforce: 'post',
    transformIndexHtml(html) {
      return html.replace(
        /<link rel="stylesheet"([^>]*?)href="(\/assets\/[^"]+\.css)"([^>]*?)>/g,
        (_match, before: string, href: string, after: string) => {
          const attrs = `${before}${after}`.trim()
          const extra = attrs ? ` ${attrs}` : ''
          return [
            `<link rel="preload" as="style"${extra} href="${href}">`,
            `<link id="app-stylesheet" rel="stylesheet" media="print"${extra} href="${href}" onload="this.onload=null;this.media='all';this.dataset.loaded='1'">`,
            `<noscript><link rel="stylesheet"${extra} href="${href}"></noscript>`,
          ].join('\n    ')
        }
      )
    },
  }
}

export default defineConfig({
  plugins: [vue(), tailwindcss(), nonBlockingEntryCss()],
  build: {
    rollupOptions: {
      output: {
        manualChunks: {
          'vue-vendor': ['vue', 'vue-router', 'pinia'],
          'ui-primitives': ['reka-ui', 'vue-sonner', 'lucide-vue-next'],
        },
      },
    },
  },
  server: {
    port: 5173,
    proxy: {
      '/api/ws': {
        target: 'ws://127.0.0.1:8000',
        ws: true,
        changeOrigin: true,
        configure: (proxy) => {
          proxy.on('proxyReqWs', (proxyReq) => {
            proxyReq.setHeader('origin', 'http://127.0.0.1:8000')
          })
        },
      },
      '/api': {
        target: 'http://127.0.0.1:8000',
        changeOrigin: false,
      },
    },
  },
})

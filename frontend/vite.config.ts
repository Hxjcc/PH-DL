import { defineConfig, type Plugin } from 'vite'
import vue from '@vitejs/plugin-vue'
import tailwindcss from '@tailwindcss/vite'
import {
  SESSION_CACHE_MAX_CHARS, SESSION_CACHE_TTL_MS, SESSION_CACHE_VERSION, SESSION_LOGOUT_KEY,
} from './src/stores/sessionCache'

const cachePolicy: Plugin = {
  name: 'phdl-session-cache-policy',
  transformIndexHtml(html) {
    return html.replace('null /* session-cache-policy */', JSON.stringify({
      version: SESSION_CACHE_VERSION, ttl: SESSION_CACHE_TTL_MS, max: SESSION_CACHE_MAX_CHARS, logout: SESSION_LOGOUT_KEY,
    }))
  },
}

const ROUTE_CHUNK_PATHS: Record<string, string> = {
  DownloadView: '/',
  JobsView: '/jobs',
  TargetsView: '/targets',
  HistoryView: '/history',
  LogsView: '/logs',
  SettingsView: '/settings',
  LoginView: '/login',
}

function smartBootAssets(): Plugin {
  return {
    name: 'phdl-smart-boot-assets',
    apply: 'build',
    enforce: 'post',
    transformIndexHtml(html, ctx) {
      const entryJsMatch = html.match(/<script type="module"[^>]*src="(\/assets\/[^"]+\.js)"[^>]*><\/script>/)
      const entryCssList = Array.from(
        html.matchAll(/<link rel="stylesheet"[^>]*href="(\/assets\/[^"]+\.css)"[^>]*>/g),
        (m) => m[1],
      )
      const entryJs = entryJsMatch?.[1]
      if (!entryJs || entryCssList.length === 0) return html

      const alreadyPreloaded = new Set<string>([
        entryJs,
        ...Array.from(html.matchAll(/<link rel="modulepreload"[^>]*href="(\/assets\/[^"]+\.js)"[^>]*>/g), (m) => m[1]),
      ])
      const entryCssSet = new Set(entryCssList)

      let fontsCss = ''
      const warmFonts: string[] = []
      const routeAssets: Record<string, { js: string[]; css: string[] }> = {}
      const bundle = ctx.bundle
      if (bundle) {
        const collectRouteDeps = (fileName: string) => {
          const js: string[] = []
          const css = new Set<string>()
          const seen = new Set<string>()
          const visit = (name: string, isRoot: boolean) => {
            if (seen.has(name)) return
            seen.add(name)
            const chunk = bundle[name]
            if (!chunk || chunk.type !== 'chunk') return
            const href = `/${chunk.fileName}`
            if (isRoot || !alreadyPreloaded.has(href)) js.push(href)
            const meta = (chunk as { viteMetadata?: { importedCss?: Set<string> } }).viteMetadata
            if (meta?.importedCss) {
              for (const f of meta.importedCss) {
                const cssHref = `/${f}`
                if (!entryCssSet.has(cssHref)) css.add(cssHref)
              }
            }
            for (const dep of chunk.imports) visit(dep, false)
          }
          visit(fileName, true)
          return { js, css: [...css] }
        }

        for (const item of Object.values(bundle)) {
          if (item.type === 'asset') {
            if (/^assets\/fonts-[^/]+\.css$/.test(item.fileName)) {
              fontsCss = `/${item.fileName}`
            } else if (/^assets\/(?:inter-(?:latin|cyrillic)-wght-normal|noto-sans-sc-11[789]-wght-normal)-[^/]+\.woff2$/.test(item.fileName)) {
              warmFonts.push(`/${item.fileName}`)
            }
          } else if (item.type === 'chunk' && item.name in ROUTE_CHUNK_PATHS) {
            routeAssets[ROUTE_CHUNK_PATHS[item.name]] = collectRouteDeps(item.fileName)
          }
        }
      }

      // Cold open (boot-splash-active): keep entry CSS & JS non-blocking so #boot-splash paints at 0ms.
      // Warm F5 (!boot-splash-active): preload cached route chunks + core fonts in parallel and mark CSS,
      // fonts, route CSS, #app expectation, and a static inline module importing entry + matched route with
      // blocking="render" so Chromium Paint Holding swaps old->new in one atomic frame.
      const preloads = entryCssList.map((href) => `<link rel="preload" as="style" crossorigin href="${href}">`)
      const noscripts = entryCssList.map((href) => `<link rel="stylesheet" crossorigin href="${href}">`).join('')
      const loaderScript = [
        ...preloads,
        `<script>`,
        `      ;(function () {`,
        `        var cold = document.documentElement.classList.contains('boot-splash-active')`,
        `        var d = document`,
        `        var h = d.head`,
        `        var entryJs = ${JSON.stringify(entryJs)}`,
        `        var failed = false`,
        `        window.__PHDL_BOOT_FAILED__ = function () {`,
        `          if (failed) return`,
        `          failed = true`,
        `          try {`,
        `            var key = 'phdl-boot-retry-' + entryJs`,
        `            if (!sessionStorage.getItem(key)) {`,
        `              sessionStorage.setItem(key, '1')`,
        `              location.reload()`,
        `              return`,
        `            }`,
        `          } catch (e) {}`,
        `          function showFailure() {`,
        `            d.documentElement.classList.remove('boot-splash-active')`,
        `            var root = d.getElementById('app') || d.body`,
        `            var card = d.createElement('section')`,
        `            card.setAttribute('role', 'alert')`,
        `            card.style.cssText = 'margin:20vh auto;padding:24px;max-width:26rem;border:1px solid #8886;border-radius:16px;text-align:center;font:16px system-ui'`,
        `            var message = d.createElement('p')`,
        `            message.textContent = '页面资源加载失败，请检查网络连接后刷新。'`,
        `            var retry = d.createElement('button')`,
        `            retry.type = 'button'`,
        `            retry.textContent = '刷新页面'`,
        `            retry.style.cssText = 'background:#ea580c;color:white;border:0;border-radius:8px;padding:10px 18px;margin-top:16px;cursor:pointer'`,
        `            retry.onclick = function () { location.reload() }`,
        `            card.appendChild(message)`,
        `            card.appendChild(retry)`,
        `            root.replaceChildren(card)`,
        `          }`,
        `          if (d.body) showFailure()`,
        `          else d.addEventListener('DOMContentLoaded', showFailure, { once: true })`,
        `        }`,
        `        var entryCss = ${JSON.stringify(entryCssList)}`,
        `        var warmFonts = ${JSON.stringify(warmFonts)}`,
        `        var routes = ${JSON.stringify(routeAssets)}`,
        `        var path = (location.pathname || '/').replace(/\\/+$/, '') || '/'`,
        `        var routePath = routes[path] ? path : '/'`,
        `        var matched = routes[routePath]`,
        `        function addModulePreload(href) {`,
        `          var mp = d.createElement('link')`,
        `          mp.rel = 'modulepreload'`,
        `          mp.crossOrigin = ''`,
        `          mp.href = href`,
        `          h.appendChild(mp)`,
        `        }`,
        `        var coarse = !!(window.matchMedia && window.matchMedia('(pointer: coarse)').matches)`,
        `        addModulePreload(entryJs)`,
        `        if (matched) {`,
        `          for (var p = 0; p < matched.js.length; p++) addModulePreload(matched.js[p])`,
        `          if (cold && matched.css.length > 0) {`,
        `            for (var c = 0; c < matched.css.length; c++) {`,
        `              var cp = d.createElement('link')`,
        `              cp.rel = 'preload'`,
        `              cp.as = 'style'`,
        `              cp.crossOrigin = ''`,
        `              cp.href = matched.css[c]`,
        `              h.appendChild(cp)`,
        `            }`,
        `          }`,
        `        }`,
        `        if (!coarse) {`,
        `          for (var k = 0; k < warmFonts.length; k++) {`,
        `            var fp = d.createElement('link')`,
        `            fp.rel = 'preload'`,
        `            fp.as = 'font'`,
        `            fp.type = 'font/woff2'`,
        `            fp.crossOrigin = ''`,
        `            fp.href = warmFonts[k]`,
        `            h.appendChild(fp)`,
        `          }`,
        `        }`,
        `        for (var i = 0; i < entryCss.length; i++) {`,
        `          (function (href) {`,
        `            var css = d.createElement('link')`,
        `            css.dataset.appStylesheet = '1'`,
        `            css.rel = 'stylesheet'`,
        `            css.crossOrigin = ''`,
        `            css.href = href`,
        `            if (cold) {`,
        `              css.media = 'print'`,
        `              css.onload = function () { css.onload = null; css.media = 'all'; css.dataset.loaded = '1' }`,
        `            } else {`,
        `              css.setAttribute('blocking', 'render')`,
        `              css.onload = function () { css.onload = null; css.dataset.loaded = '1' }`,
        `            }`,
        `            h.appendChild(css)`,
        `          })(entryCss[i])`,
        `        }`,
        fontsCss
          ? [
              `        if (!coarse) {`,
              `          var f = d.createElement('link')`,
              `          f.id = 'app-fonts-stylesheet'`,
              `          f.rel = 'stylesheet'`,
              `          f.crossOrigin = ''`,
              `          f.href = ${JSON.stringify(fontsCss)}`,
              `          if (cold) {`,
              `            f.media = 'print'`,
              `            f.onload = function () { f.onload = null; f.media = 'all'; f.dataset.loaded = '1' }`,
              `          } else {`,
              `            f.setAttribute('blocking', 'render')`,
              `            f.onload = function () { f.onload = null; f.dataset.loaded = '1' }`,
              `          }`,
              `          h.appendChild(f)`,
              `        }`,
            ].join('\n')
          : '',
        `        if (!cold) {`,
        `          var exp = d.createElement('link')`,
        `          exp.rel = 'expect'`,
        `          exp.href = '#app'`,
        `          exp.setAttribute('blocking', 'render')`,
        `          h.appendChild(exp)`,
        `          if (matched && matched.css.length > 0) {`,
        `            for (var j = 0; j < matched.css.length; j++) {`,
        `              var rc = d.createElement('link')`,
        `              rc.rel = 'stylesheet'`,
        `              rc.crossOrigin = ''`,
        `              rc.href = matched.css[j]`,
        `              rc.setAttribute('blocking', 'render')`,
        `              h.appendChild(rc)`,
        `            }`,
        `          }`,
        `          if (matched && matched.js[0]) {`,
        `            window.__PHDL_MANUAL_BOOT__ = 1`,
        `            var m = d.createElement('script')`,
        `            m.type = 'module'`,
        `            m.setAttribute('blocking', 'render')`,
        `            var fallbackTried = false`,
        `            m.onerror = function () {`,
        `              if (fallbackTried) return window.__PHDL_BOOT_FAILED__()`,
        `              fallbackTried = true`,
        `              if (window.__PHDL_BOOT__) {`,
        `                Promise.resolve(window.__PHDL_BOOT__()).catch(window.__PHDL_BOOT_FAILED__)`,
        `                return`,
        `              }`,
        `              window.__PHDL_MANUAL_BOOT__ = 0`,
        `              var fb = d.createElement('script')`,
        `              fb.type = 'module'`,
        `              fb.crossOrigin = ''`,
        `              fb.src = entryJs`,
        `              fb.onerror = window.__PHDL_BOOT_FAILED__`,
        `              h.appendChild(fb)`,
        `            }`,
        `            m.textContent =`,
        `              'import ' + JSON.stringify(entryJs) +`,
        `              ';import c from ' + JSON.stringify(matched.js[0]) +`,
        `              ';try{if(!window.__PHDL_BOOT__)throw 0;await (window.__PHDL_BOOT__&&window.__PHDL_BOOT__({path:' + JSON.stringify(routePath) + ',component:c}))}catch{window.__PHDL_BOOT_FAILED__()}'`,
        `            h.appendChild(m)`,
        `            return`,
        `          }`,
        `        }`,
        `        var s = d.createElement('script')`,
        `        s.type = 'module'`,
        `        s.crossOrigin = ''`,
        `        s.src = entryJs`,
        `        s.onerror = window.__PHDL_BOOT_FAILED__`,
        `        if (!cold) s.setAttribute('blocking', 'render')`,
        `        h.appendChild(s)`,
        `      })()`,
        `    </script>`,
        `    <noscript>${noscripts}</noscript>`,
      ]
        .filter(Boolean)
        .join('\n    ')

      let injected = false
      return html
        .replace(/<script type="module"[^>]*src="\/assets\/[^"]+\.js"[^>]*><\/script>\s*/g, '')
        .replace(/<link rel="stylesheet"[^>]*href="\/assets\/[^"]+\.css"[^>]*>\s*/g, () => {
          if (injected) return ''
          injected = true
          return `${loaderScript}\n  `
        })
    },
  }
}

export default defineConfig({
  plugins: [vue(), tailwindcss(), cachePolicy, smartBootAssets()],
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

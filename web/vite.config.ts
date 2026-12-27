import fs from 'node:fs'
import path from 'node:path'
import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

const preserveGitkeep = {
  name: 'preserve-gitkeep',
  closeBundle() {
    fs.writeFileSync(path.resolve('dist/.gitkeep'), '')
  },
}

export default defineConfig({
  plugins: [react(), preserveGitkeep],
  server: {
    port: 5173,
    proxy: {
      '/api': {
        target: 'http://127.0.0.1:8090',
        changeOrigin: true,
      },
      '/healthz': {
        target: 'http://127.0.0.1:8090',
        changeOrigin: true,
      },
    },
  },
  build: {
    outDir: 'dist',
    emptyOutDir: true,
    sourcemap: false,
    rollupOptions: {
      output: {
        manualChunks(id) {
          if (
            id.includes('node_modules/react/') ||
            id.includes('node_modules/react-dom/') ||
            id.includes('node_modules/scheduler/') ||
            id.includes('node_modules\\react\\') ||
            id.includes('node_modules\\react-dom\\') ||
            id.includes('node_modules\\scheduler\\')
          ) {
            return 'react-vendor'
          }
          return undefined
        },
      },
    },
  },
})

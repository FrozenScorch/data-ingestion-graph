import adapter from '@sveltejs/adapter-node';
import { vitePreprocess } from '@sveltejs/vite-plugin-svelte';
import { sveltekit } from '@sveltejs/kit/vite';
import tailwindcss from '@tailwindcss/vite';
import { defineConfig } from 'vite';

export default defineConfig({
  plugins: [
    tailwindcss(),
    sveltekit({
      alias: { '$lib': 'src/lib' },
      preprocess: vitePreprocess(),
      adapter: adapter({ out: 'build', precompress: false })
    })
  ],
  server: {
    port: 3000,
    host: true,
    proxy: {
      '/api': {
        target: 'http://localhost:8040',
        changeOrigin: true
      },
      '/ws': {
        target: 'ws://localhost:8040',
        ws: true
      }
    }
  }
});

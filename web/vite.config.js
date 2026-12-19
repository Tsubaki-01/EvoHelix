import { defineConfig } from 'vite';

export default defineConfig({
  esbuild: { jsx: 'automatic' },
  plugins: [
    {
      name: 'react-query-client-directive',
      apply: 'build',
      transform(code, id) {
        if (id.includes('/@tanstack/react-query/') && code.startsWith('"use client";')) {
          return code.slice('"use client";'.length);
        }
      },
    },
  ],
  server: {
    port: 5173,
    proxy: {
      '/api': { target: process.env.VITE_CONSOLE_URL || 'http://127.0.0.1:8095', changeOrigin: true },
    },
  },
});

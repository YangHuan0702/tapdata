import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';

export default defineConfig({
  plugins: [react()],
  server: {
    proxy: {
      '/tapflow-api': {
        target: 'http://localhost:18080',
        rewrite: path => path.replace(/^\/tapflow-api/, '/api'),
      },
    },
  },
});

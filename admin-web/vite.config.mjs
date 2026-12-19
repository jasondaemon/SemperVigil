import { defineConfig } from 'vite';

export default defineConfig({
  base: '/admin/workspace/',
  build: {
    rolldownOptions: {
      // This static browser build has no React Server Component boundary.
      checks: { moduleLevelDirective: false },
    },
  },
  oxc: { jsx: { runtime: 'automatic' } },
});

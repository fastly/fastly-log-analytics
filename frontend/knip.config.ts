/**
 * Knip configuration for dead-export and unused-dependency detection (`make knip`).
 *
 * Intentional exclusions:
 *   - Vendored shadcn/base-ui primitives (`components/ui/*`) expose full variant APIs.
 *   - Dynamic `import('plotly.js-cartesian-dist-min')` in `components/PlotlyChart/index.tsx`.
 *   - CLI-invoked `openapi-typescript` (`npm run gen:types`).
 */
import type { KnipConfig } from 'knip'

const config: KnipConfig = {
  entry: [
    'app/**/{page,layout,loading,error,not-found,route,template,default,global-error}.{ts,tsx}',
    'next.config.{js,mjs,ts}',
    '__tests__/**/*.{test,spec}.{ts,tsx}',
    '__tests__/helpers/**/*.{ts,tsx}',
    'e2e/**/*.{ts,tsx}',
    'scripts/**/*.{js,mjs,ts}',
    'lib/workers/*.ts',
    'lib/cloud-engine/**/*.worker.ts',
    'lib/cloud-engine/**/*.test.{ts,tsx}',
    'lib/cloud-engine/tools/**/*.ts',
  ],

  project: ['**/*.{ts,tsx}!'],

  ignore: [
    // Shadcn UI is a vendored design system; every component file
    // exports the full variant API even when no current page uses
    // every export. Treat the whole dir as ignored.
    'components/ui/**',
    // Generated on every commit via the regen-openapi pre-commit
    // hook. Operation IDs and schema definitions aren't always
    // consumed by hand-written TS.
    'types/api.generated.ts',
    'lib/cloud-engine/cloud-api.generated.ts',
  ],

  ignoreDependencies: [
    // Tailwind / shadcn ecosystem deps loaded via PostCSS / shadcn
    // CLI / Tailwind's content-scan pipeline. Knip's import graph
    // doesn't traverse CSS imports or shadcn's vendoring pipeline.
    'tailwindcss',
    'tw-animate-css',
    'shadcn',
    // CodeMirror commands sub-package — pulled in transitively by
    // @codemirror/view (which is a direct dep) and used in
    // components/CodeEditor for keymap composition. Knip resolves
    // this as "unlisted" because the import looks transitive.
    '@codemirror/commands',
  ],

  ignoreBinaries: [
    'uv',
  ],
}

export default config

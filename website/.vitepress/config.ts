import {defineConfig} from 'vitepress'
import {withMermaid} from 'vitepress-plugin-mermaid'

const REPO = 'https://github.com/allentv/balt'

export default withMermaid(
  defineConfig({
  // Diagrams stay in the paper world: neutral grays, no lavender default.
  mermaid: {theme: 'neutral'},
  title: 'balt',
  description: 'Bounded Arrow Loading Transport — documentation',
  // Content lives at the repo root: docs/** becomes /docs/*, and the six
  // root-level documents are served at / routes (mirrors the old two-instance
  // setup). Only .md files under the excludes below become pages.
  srcDir: '..',
  srcExclude: [
    'src/**',
    'tests/**',
    'openspec/**',
    'dist/**',
    'website/**',
    '.agents/**',
    '.github/**',
    '.impeccable/**',
    '.venv/**',
    '**/node_modules/**',
    '**/__pycache__/**',
    'PRODUCT.md',
  ],
  base: '/balt/',
  cleanUrls: true,
  lastUpdated: true,
  // The world is light-only (see theme/style.css); drop the appearance toggle.
  appearance: false,
  // The default theme's fonts.css emits an Inter @font-face set; this world
  // loads IBM Plex Sans/Mono and Source Serif 4 from the head links, so drop
  // the file from the bundle — nothing may resolve to Inter.
  vite: {
    plugins: [
      {
        name: 'balt:drop-default-webfonts',
        enforce: 'pre',
        transform(_code: string, id: string) {
          if (/[\\/]fonts\.css(?:\?|$)/.test(id)) return ''
        },
      },
    ],
  },
  head: [
    ['link', {rel: 'preconnect', href: 'https://fonts.googleapis.com'}],
    [
      'link',
      {rel: 'preconnect', href: 'https://fonts.gstatic.com', crossorigin: ''},
    ],
    [
      'link',
      {
        rel: 'stylesheet',
        href: 'https://fonts.googleapis.com/css2?family=IBM+Plex+Mono:wght@400;500&family=IBM+Plex+Sans:wght@500;600&family=Source+Serif+4:ital,opsz,wght@0,8..60,400;0,8..60,600;1,8..60,400&display=swap',
      },
    ],
    ['meta', {name: 'theme-color', content: '#EFE7D6'}],
  ],
  themeConfig: {
    nav: [
      {
        text: 'Get started',
        link: '/docs/intro',
        activeMatch: '/docs/intro|/docs/quickstart|/docs/compare',
      },
      {text: 'Connectors', link: '/docs/connectors/overview', activeMatch: '/docs/connectors/'},
      {text: 'Guides', link: '/docs/guides/orchestration', activeMatch: '/docs/guides/'},
      {text: 'Spec', link: '/SPEC'},
      {text: 'GitHub', link: REPO},
    ],
    sidebar: {
      // Prefix matching: /docs/* pages get the docs tree, everything else
      // (root documents) falls through to the repository tree.
      '/docs/': [
        {
          text: 'Get started',
          collapsed: false,
          items: [
            {text: 'What is balt?', link: '/docs/intro'},
            {text: 'Compare', link: '/docs/compare'},
            {text: 'Quickstart', link: '/docs/quickstart'},
          ],
        },
        {
          text: 'Connectors',
          collapsed: false,
          items: [
            {text: 'Overview', link: '/docs/connectors/overview'},
            {text: 'Catalog', link: '/docs/connectors/catalog'},
          ],
        },
        {
          text: 'Guides',
          collapsed: false,
          items: [
            {text: 'Running in orchestrators', link: '/docs/guides/orchestration'},
            {text: 'Logging', link: '/docs/logging'},
          ],
        },
        {
          text: 'Reference',
          collapsed: false,
          items: [
            {text: 'Support & stability policy', link: '/docs/support'},
            {text: 'ADRs', link: '/docs/adr/README'},
            {text: '0001 · Dependency policy', link: '/docs/adr/0001-core-dependency-policy'},
            {
              text: '0002 · StreamSpec schemas',
              link: '/docs/adr/0002-schemas-are-streamspec-constants',
            },
            {
              text: '0003 · Cloud SDKs in connectors',
              link: '/docs/adr/0003-cloud-sdks-in-connectors',
            },
          ],
        },
      ],
      '/': [
        {
          text: 'Repository',
          collapsed: false,
          items: [
            {text: 'Architecture', link: '/ARCHITECTURE'},
            {text: 'Contributing', link: '/CONTRIBUTING'},
            {text: 'Security policy', link: '/SECURITY'},
            {text: 'Agent rules', link: '/AGENTS'},
            {text: 'README', link: '/README'},
            {text: 'Examples', link: '/examples/README'},
            {text: 'Design system', link: '/DESIGN'},
            {text: 'Spec', link: '/SPEC'},
          ],
        },
      ],
    },
    search: {provider: 'local'},
    notFound: {
      title: 'Page not found',
      quote: 'No card is filed under this address.',
      linkLabel: 'back to the lobby',
      linkText: 'Back to the lobby',
    },
    editLink: {pattern: `${REPO}/edit/main/:path`, text: 'Edit this page on GitHub'},
    outline: {level: [2, 3], label: 'On this page'},
    lastUpdatedText: 'Updated',
    docFooter: {prev: 'Previous', next: 'Next'},
    footer: {
      message: 'Apache License 2.0 — no server, no control plane.',
      copyright: 'balt on GitHub · balt-etl on PyPI',
    },
  },
  }),
)
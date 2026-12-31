import {themes as prismThemes} from 'prism-react-renderer';
import type {Config} from '@docusaurus/types';
import type * as Preset from '@docusaurus/preset-classic';
import {
  buildDocsVersionConfig,
  buildSitemapConfig,
  robotsTxtPlugin,
} from './seoConfig';

const siteUrl = 'https://queryflux.dev';
const siteCanonicalUrl = siteUrl;
const siteDescription =
  'Open-source SQL proxy and router in Rust: one endpoint for tools and AI agents across Trino, DuckDB, StarRocks and more, with routing and guardrails.';

/** GA4 measurement ID (G-…). Optional — omit locally; set in deploy via vars.GA_MEASUREMENT_ID. */
const gaMeasurementId = process.env.GA_MEASUREMENT_ID;

const config: Config = {
  title: 'QueryFlux',
  tagline: 'Universal SQL query proxy and router in Rust',
  // Google shows the favicon in results only if it is square (at least 48×48).
  favicon: 'img/queryflux-tab-icon.png',

  url: siteUrl,
  baseUrl: '/',

  // Used by `npm run deploy` to pick the target repo — must match `git remote` (org/repo).
  organizationName: 'lakeops-org',
  projectName: 'queryflux',

  // Baked at build/start time (Node); read in the client via siteConfig.customFields.
  // OPENPANEL_CLIENT_ID comes from the environment (local export / GitHub Actions vars).
  // Empty string from unset Actions vars is treated as missing — OpenPanel stays off.
  customFields: {
    openPanelClientId: process.env.OPENPANEL_CLIENT_ID?.trim() || undefined,
    openPanelDisabled:
      process.env.OPENPANEL_DISABLED === 'true' ||
      !process.env.OPENPANEL_CLIENT_ID?.trim(),
  },

  // https://docusaurus.io/docs/deployment#deploying-to-github-pages
  trailingSlash: false,

  onBrokenLinks: 'throw',

  markdown: {
    mermaid: true,
  },
  themes: ['@docusaurus/theme-mermaid'],

  // https://docusaurus.io/docs/seo — global <head> injection
  headTags: [
    // GitHub Pages cannot send headers. No plugins, no changed base URL, forms post only to this site.
    {
      tagName: 'meta',
      attributes: {
        'http-equiv': 'Content-Security-Policy',
        content: "base-uri 'self'; form-action 'self'; object-src 'none'",
      },
    },
    {
      tagName: 'link',
      attributes: {
        rel: 'preconnect',
        href: 'https://github.com',
      },
    },
    {
      tagName: 'script',
      attributes: {
        type: 'application/ld+json',
      },
      innerHTML: JSON.stringify({
        '@context': 'https://schema.org',
        '@type': 'SoftwareSourceCode',
        name: 'QueryFlux',
        description:
          'Open-source SQL query proxy and router in Rust. Front protocols include Trino HTTP, PostgreSQL wire, MySQL wire, Snowflake HTTP, Arrow Flight, and MCP; backends include Trino, DuckDB, StarRocks, and more with routing, guardrails, and sqlglot dialect translation.',
        url: siteCanonicalUrl,
        codeRepository: 'https://github.com/lakeops-org/queryflux',
        license: 'https://www.apache.org/licenses/LICENSE-2.0',
        programmingLanguage: 'Rust',
      }),
    },
    {
      tagName: 'script',
      attributes: {
        type: 'application/ld+json',
      },
      innerHTML: JSON.stringify({
        '@context': 'https://schema.org',
        '@type': 'WebSite',
        name: 'QueryFlux',
        url: siteCanonicalUrl,
        description:
          'Docs, blog, and community for QueryFlux — one SQL endpoint for tools and AI agents across many engines.',
        publisher: {
          '@type': 'Organization',
          name: 'LakeOps',
          url: 'https://lakeops.dev',
          sameAs: [
            'https://github.com/lakeops-org/queryflux',
            'https://twitter.com/lakeops',
          ],
        },
      }),
    },
    {
      tagName: 'script',
      attributes: {
        type: 'application/ld+json',
      },
      innerHTML: JSON.stringify({
        '@context': 'https://schema.org',
        '@type': 'Organization',
        name: 'QueryFlux',
        url: siteCanonicalUrl,
        logo: `${siteCanonicalUrl}/img/queryflux-tab-icon.png`,
        sameAs: [
          'https://github.com/lakeops-org/queryflux',
          'https://twitter.com/lakeops',
        ],
      }),
    },
  ],

  i18n: {
    defaultLocale: 'en',
    locales: ['en'],
  },

  // Highlights search terms on Docusaurus pages opened from the Next.js search.
  clientModules: ['./src/clientModules/nextSearchHighlight.js'],

  // https://docusaurus.io/docs/search#using-local-search — offline index, no Algolia
  plugins: [
    robotsTxtPlugin,
    [
      '@cmfcmf/docusaurus-search-local',
      {
        indexBlog: true,
        indexPages: true,
        language: 'en',
      },
    ],
  ],

  presets: [
    [
      'classic',
      {
        docs: {
          sidebarPath: './sidebars.ts',
          editUrl:
            'https://github.com/lakeops-org/queryflux/tree/main/website/',
          // https://docusaurus.io/docs/versioning — latest = first entry in versions.json
          // SEO: only latest is indexable; see seoConfig.ts (reads versions.json each build)
          versions: buildDocsVersionConfig(),
          // Also feeds sitemap <lastmod> from each file's last git commit.
          showLastUpdateTime: true,
        },
        blog: {
          showReadingTime: true,
          blogTitle: 'QueryFlux blog',
          blogDescription: 'Why QueryFlux exists, how it works, and how teams run SQL for tools and AI agents across many engines.',
          blogSidebarCount: 0,
          postsPerPage: 'ALL',
          editUrl: 'https://github.com/lakeops-org/queryflux/tree/main/website/',
          onUntruncatedBlogPosts: 'throw',
          showLastUpdateTime: true,
        },
        // https://docusaurus.io/docs/api/plugins/@docusaurus/plugin-google-gtag
        // Bundled with preset-classic; inactive in development, active in production builds.
        gtag: gaMeasurementId
          ? {
              trackingID: gaMeasurementId,
              anonymizeIP: true,
            }
          : undefined,
        sitemap: buildSitemapConfig(),
        theme: {
          customCss: ['./src/css/custom.css', './src/css/docs.css', './src/css/blog.css'],
        },
      } satisfies Preset.Options,
    ],
  ],

  themes: ['@docusaurus/theme-mermaid'],

  markdown: {
    mermaid: true,
  },

  themeConfig: {
    // Default og/twitter image (homepage hero banner); width/height in metadata below.
    image: 'img/queryflux-hero-banner.png',
    // New visitors start in dark; do not follow OS prefers-color-scheme.
    colorMode: {
      defaultMode: 'dark',
      disableSwitch: true,
      respectPrefersColorScheme: false,
    },
    navbar: {
      title: 'QueryFlux',
      hideOnScroll: false,
      items: [
        {
          type: 'docSidebar',
          sidebarId: 'docsSidebar',
          position: 'left',
          label: 'Docs',
          className: 'navbar-item-docs-mobile',
        },
        {
          to: '/blog',
          label: 'Blog',
          position: 'left',
        },
        {
          to: '/community',
          label: 'Community',
          position: 'left',
        },
        {
          type: 'docsVersionDropdown',
          position: 'left',
          className: 'navbar-item-collapse-mobile',
        },
        {
          type: 'search',
          position: 'left',
        },
        {
          href: 'https://github.com/lakeops-org/queryflux/tree/main',
          position: 'right',
          className: 'navbar-link-github navbar-item-collapse-mobile',
          'aria-label': 'QueryFlux repository on GitHub',
          html: '<svg width="22" height="22" viewBox="0 0 98 96" xmlns="http://www.w3.org/2000/svg" aria-hidden="true"><path fill="currentColor" fill-rule="evenodd" clip-rule="evenodd" d="M48.854 0C21.839 0 0 22 0 49.217c0 21.756 13.993 40.172 33.405 46.69 2.427.49 3.316-1.059 3.316-2.362 0-1.141-.08-5.052-.08-9.127-13.59 2.934-16.42-5.867-16.42-5.867-2.184-5.704-5.42-7.17-5.42-7.17-4.448-3.015.324-3.015.324-3.015 4.934.326 7.523 5.052 7.523 5.052 4.367 7.496 11.404 5.378 14.235 4.074.404-3.178 1.699-5.378 3.074-6.6-10.839-1.195-22.179-5.378-22.179-24.057 0-5.378 1.939-9.778 5.014-13.173-.503-1.196-2.184-6.02.478-12.518 0 0 4.075-1.302 13.406 4.994 4.002-1.079 8.29-1.619 12.548-1.619 4.259 0 8.546.54 12.548 1.619 9.318-6.296 13.393-4.994 13.393-4.994 2.662 6.498 1.003 11.322.478 12.518 3.08 3.395 5.014 7.795 5.014 13.173 0 18.795-11.354 22.848-22.194 24.043 1.741 1.508 3.302 4.407 3.302 8.927 0 6.434-.057 11.621-.057 13.173 0 1.304.869 2.852 3.316 2.367 19.394-6.518 33.382-24.934 33.382-46.69C97.708 22 75.788 0 48.854 0z"/></svg>',
        },
      ],
    },
    footer: {
      style: 'dark',
      links: [
        {
          title: 'Documentation',
          items: [
            {label: 'Overview', to: '/docs/intro'},
            {label: 'Getting started', to: '/docs/getting-started'},
            {label: 'Installation', to: '/docs/installation/overview'},
            {label: 'Studio', to: '/docs/studio'},
            {label: 'Configuration', to: '/docs/configuration'},
            {label: 'Architecture', to: '/docs/architecture/overview'},
          ],
        },
        {
          title: 'Project',
          items: [
            {label: 'Blog', to: '/blog'},
            {label: 'Community', to: '/community'},
            {label: 'Development', to: '/docs/development'},
            {label: 'Contribute', to: '/docs/contribute'},
            {label: 'Roadmap', to: '/docs/roadmap'},
          ],
        },
        {
          title: 'Repository',
          items: [
            {
              label: 'GitHub',
              href: 'https://github.com/lakeops-org/queryflux',
            },
            {
              label: 'Issues',
              href: 'https://github.com/lakeops-org/queryflux/issues',
            },
            {
              label: 'Discussions',
              href: 'https://github.com/lakeops-org/queryflux/discussions',
            },
          ],
        },
        {
          title: null,
          className: 'footer__col--lakeops',
          items: [],
        },
      ],
      copyright: `Copyright © ${new Date().getFullYear()} QueryFlux contributors. QueryFlux documentation — Apache-2.0.`,
    },
    prism: {
      theme: prismThemes.nightOwlLight,
      darkTheme: prismThemes.nightOwl,
      additionalLanguages: ['rust', 'yaml', 'bash', 'python'],
    },
    // https://docusaurus.io/docs/seo#global-metadata — site-wide defaults; per-page title/description/OG come from Layout or doc frontmatter
    metadata: [
      {
        name: 'keywords',
        content:
          'QueryFlux, SQL proxy, query router, AI agents, MCP, Trino, DuckDB, StarRocks, PostgreSQL, MySQL, Arrow Flight, sqlglot, lakehouse, LakeOps, Rust',
      },
      {
        name: 'description',
        content: siteDescription,
      },
      // Pages marked noindex replace this tag. Don't add a googlebot tag: it would
      // survive on those pages and contradict their noindex.
      {
        name: 'robots',
        content: 'index, follow, max-image-preview:large, max-snippet:-1, max-video-preview:-1',
      },
      {property: 'og:site_name', content: 'QueryFlux'},
      {property: 'og:type', content: 'website'},
      {property: 'og:locale', content: 'en_US'},
      {property: 'og:image:alt', content: 'QueryFlux multi-engine query routing overview'},
      {name: 'twitter:card', content: 'summary_large_image'},
      {name: 'twitter:site', content: '@lakeops'},
      {name: 'twitter:image:alt', content: 'QueryFlux multi-engine query routing overview'},
      {property: 'og:image:type', content: 'image/png'},
      {property: 'og:image:width', content: '1200'},
      {property: 'og:image:height', content: '799'},
    ],
  } satisfies Preset.ThemeConfig,
};

export default config;

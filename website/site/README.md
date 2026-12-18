# queryflux.dev on Next.js

The QueryFlux website is moving from Docusaurus to Next.js 16, one section at a
time. This folder is the Next.js site. Until the move is finished it lives next
to the Docusaurus site in `website/`, and both read the same content:
`../docs`, `../versioned_docs`, `../versioned_sidebars`, `../blog` and `../static`.

## Commands

| Command                                                             | What it does                                                                                                                                |
| ------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- |
| `npm run dev`                                                       | Dev server on http://localhost:3000                                                                                                         |
| `npm run build`                                                     | Static export to `out/`, with all CSS in one stylesheet (see [Styles](#styles))                                                             |
| `npm run lint` / `npm run typecheck` / `npm run format:check`       | Code checks                                                                                                                                 |
| `npm run hybrid:merge`                                              | Copies the routes in `lib/hybrid-routes.json` from `out/` onto the Docusaurus build in `../build`                                           |
| `npm run search:index`                                              | Builds the Pagefind search index of the merged site into `../build/pagefind`                                                                |
| `npm run validate`                                                  | Builds everything as CI does and runs every check below against the baseline                                                                |
| `npm run test:e2e`                                                  | Functional smoke test of the merged site in Chromium, WebKit and Firefox                                                                    |
| `npm run site:check`                                                | Every page's links, anchors, head tags and social images, plus sitemap, robots, feeds and URL variants                                      |
| `npm run parity:baseline`                                           | Builds the Docusaurus site at `origin/main` into `.parity/baseline-build` and inventories it                                                |
| `npm run parity:inventory -- <dir> <out.json>`                      | Inventories a built site: routes, head tags, JSON-LD, headings, links, content text, site files                                             |
| `npm run parity:compare -- <a.json> <b.json>`                       | Fails on any difference between two inventories not allowed in `scripts/parity/allow.json`                                                  |
| `npm run parity:visual -- --base <dir> --cand <dir> --routes /,...` | Pixel, layout and style comparison in Chromium, WebKit and Firefox (`--states` for interactions, `--devices` for phone and tablet profiles) |

## How a section moves

1. Build the Next.js pages for the section and add its routes to `lib/hybrid-routes.json`.
2. Add its interactive states to `scripts/parity/states.json`.
3. `npm run validate`. The merged site must match the baseline: `parity:compare`
   (SEO, content, links, anchors) and `parity:visual` (every width, browser and
   state) report no differences beyond `allow.json`, whose every entry says why,
   and the SEO checks in `website/` and the smoke test pass.

## Search

The navbar search (Algolia's autocomplete UI, as before) reads a
[Pagefind](https://pagefind.app) index that `scripts/search-index.mjs` builds
from the exported pages. It indexes the same pages and sections as the old
`@cmfcmf/docusaurus-search-local` index, with `section` and docs `version`
filters. Until Docusaurus is gone, `../src/clientModules/nextSearchHighlight.js`
highlights the searched words on Docusaurus pages opened from a Next.js page.

## Styles

The stylesheets in `styles/site/` and the copied CSS modules are byte-identical
to the Docusaurus originals (Prettier skips them), apart from one commented
change in `components/home/styles.module.css` that keeps what the old build
actually rendered. Docusaurus served all CSS as
one file with every media query moved to the end, and the site's look depends on
that cascade. `scripts/css-bundle.mjs` rebuilds it after `next build`: one
stylesheet, media queries sorted by the same plugin and version. `next dev`
serves Next's own CSS chunks, so judge cascade details on a build.

## 404 page

`404.html` stays with Docusaurus until Docusaurus is removed. GitHub Pages
serves it for every unknown URL, and the Docusaurus app in it renders the right
page for near-miss URLs such as `/docs/intro/` (trailing slash). The Next.js 404
page must handle those too before it replaces it; `npm run test:e2e` checks them.

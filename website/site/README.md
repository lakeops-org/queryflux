# queryflux.dev on Next.js

The QueryFlux website is moving from Docusaurus to Next.js 16, one section at a
time. This folder is the Next.js site. Until the move is finished it lives next
to the Docusaurus site in `website/`, and both read the same content:
`../docs`, `../versioned_docs`, `../versioned_sidebars`, `../blog` and `../static`.

## Commands

| Command                                                             | What it does                                                                                      |
| ------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------- |
| `npm run dev`                                                       | Dev server on http://localhost:3000                                                               |
| `npm run build`                                                     | Static export to `out/`                                                                           |
| `npm run lint` / `npm run typecheck` / `npm run format:check`       | Code checks                                                                                       |
| `npm run hybrid:merge`                                              | Copies the routes in `lib/hybrid-routes.json` from `out/` onto the Docusaurus build in `../build` |
| `npm run parity:baseline`                                           | Builds the Docusaurus site at `origin/main` into `.parity/baseline-build` and inventories it      |
| `npm run parity:inventory -- <dir> <out.json>`                      | Inventories a built site: routes, head tags, JSON-LD, headings, links, content text, site files   |
| `npm run parity:compare -- <a.json> <b.json>`                       | Fails on any difference between two inventories that is not allowed                               |
| `npm run parity:visual -- --base <dir> --cand <dir> --routes /,...` | Pixel and layout comparison in Chromium, WebKit and Firefox                                       |

## How a section moves

1. Build the Next.js pages for the section and add its routes to `lib/hybrid-routes.json`.
2. `npm run build`, build the Docusaurus site, then `npm run hybrid:merge`.
3. The merged site must match the baseline: `parity:compare` (SEO, content, links,
   anchors) and `parity:visual` (every width and browser) report no differences.
4. The existing SEO checks in `website/` (`npm run seo:check`) pass on the merged site.

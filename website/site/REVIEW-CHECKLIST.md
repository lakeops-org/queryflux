# Review and release checklist: Next.js batch 1 (Home and Community)

This branch moves two pages, `/` and `/community`, from Docusaurus to the
Next.js 16 site in `website/site`. Every other URL (docs, blog, 404) is still
served by Docusaurus. The deploy merges both builds into one folder, which goes
to GitHub Pages as before. Visitors, crawlers and analytics should see no
difference.

## What changes on the live site

- `/` and `/community` (with `index.txt`, `community.txt` and the `__next.*.txt`
  files next to them) now come from Next.js, with their scripts and CSS under
  `/_next/`. HTML, head tags, text, links and pixels match the current pages.
- The navbar search now uses a [Pagefind](https://pagefind.app) index in
  `/pagefind/` on every page. The Docusaurus pages keep their old search.
- Nothing else changes: sitemap, robots.txt, llms.txt, feeds, CNAME,
  `.nojekyll`, `404.html`, docs and blog are byte-identical to `main`.

## Before merging

### In the PR

- [ ] **Docs build** (`docs-build.yml`) is green. It builds both sites, merges
      them, builds the search index and runs `seo:check` and
      `site:check --no-baseline` (links, anchors, head tags, social images,
      sitemap URLs).
- [ ] **PR title** check is green.
- [ ] Main CI and Release do not run (`website/**` is ignored), which is
      expected.

### Code to read

- `.github/workflows/deploy-website.yml`: new steps after the Docusaurus build
  (Node 22, `npm ci`, build, merge, index, checks). The analytics IDs come from
  the same repo variables as Docusaurus.
- `website/site/lib/hybrid-routes.json`: the only routes Next.js takes over.
- `website/site/scripts/hybrid/merge.mjs` and `scripts/search-index.mjs`.
- `website/src/clientModules/nextSearchHighlight.js`, registered in
  `website/docusaurus.config.ts`: the only change to the Docusaurus site. It
  highlights search terms on a Docusaurus page opened from a Next.js search
  result.
- `website/site/scripts/css-bundle.mjs`: rebuilds the single Docusaurus-style
  stylesheet. The README's "Styles" section explains why.

### Run it locally (optional, about 20 minutes)

```bash
cd website && npm ci
cd site && npm ci && npx playwright install
npm run validate
```

`validate` builds `origin/main` as the baseline, builds this branch the way CI
does, and fails on any difference in SEO, content, links or rendering
(Chromium, WebKit and Firefox at several widths) and on any failing smoke test.
It should end with every step passing.

To look around by hand:

```bash
npm run parity:serve -- ../build 3001   # after validate; serves like GitHub Pages
```

- [ ] Home: hero tabs, the animated query flow, the copy buttons, dark/light
      toggle, mobile menu (narrow the window).
- [ ] Community page.
- [ ] Search from Home: a docs hit (e.g. "trino"), a blog hit, then open a
      result. The words are highlighted on the docs page.
- [ ] Links from Home to docs and blog, and back.

### Repo settings

- [ ] Settings → Pages → Source is **GitHub Actions**. The deploy already uses
      `actions/deploy-pages` and deploys every night. The Pages API still
      reports a `gh-pages` branch source, so take a quick look.
- [ ] Settings → Variables: `OPENPANEL_CLIENT_ID` is set at repo level.
      `GA_MEASUREMENT_ID` is not, so GA is off today on both the old and new
      pages. Nothing changes here unless it is set at org level.

## After merging

The merge triggers **Deploy Website** (push to `main` touching `website/**`).
GitHub Pages caches for about 10 minutes, so check in a private window or with
a hard reload.

### Within the first hour

- [ ] **Deploy Website** run is green, both jobs.
- [ ] https://queryflux.dev/ and https://queryflux.dev/community load and look
      the same as before. View source shows `/_next/static/...`.
- [ ] Near-miss URLs still work (served by the Docusaurus 404 app as before):
      `/community/`, `/docs/intro/`, `/blog/why-queryflux/`.
- [ ] Docs and blog pages are unchanged, for example
      https://queryflux.dev/docs/intro and https://queryflux.dev/blog.
- [ ] Search from Home and from a docs page.
- [ ] Click Home → Community → Home. It navigates without a full reload (the
      `.txt` payloads load with status 200 in DevTools → Network). If they 404,
      pages still work but each click is a full page load.
- [ ] https://queryflux.dev/sitemap.xml, https://queryflux.dev/robots.txt and
      https://queryflux.dev/llms.txt are unchanged.
- [ ] Browser console on Home and Community shows no errors.
- [ ] A phone (iOS Safari or Android Chrome): Home, menu, search.

### Analytics and search engines (same day, then after a few days)

- [ ] OpenPanel: page views for `/` and `/community` keep arriving, plus
      outbound link clicks (`link_out`).
- [ ] Google Search Console: URL Inspection → Test live URL for
      `https://queryflux.dev/` and `/community`. They are indexable, the
      canonical is the same URL, and no new errors appear. The sitemap
      submission needs no action because `sitemap.xml` is unchanged.
- [ ] Share preview (LinkedIn Post Inspector, or paste the link in Slack):
      same title, description and image as before.
- [ ] After a few days: no new "Not found" or "Page with redirect" entries in
      the Search Console Pages report.

## Rollback

Revert the merge commit on `main`. The revert touches `website/**`, so Deploy
Website runs again and puts back the Docusaurus-only site in a few minutes.
Nothing outside `website/` and the two website workflows changed, and no
settings, secrets or DNS changed.

## Known issues (not from this change)

These are on the current site too and are left for a later batch:

- A React hydration warning (#418) on `/docs/access-control/opa` and
  `/docs/access-control/cerbos` (and their `/docs/next/` versions).
- The "Skip to main content" link loses focus after use.

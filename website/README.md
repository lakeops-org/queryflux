# queryflux.dev

The QueryFlux website: landing pages, documentation and blog. It is a
[Next.js](https://nextjs.org) app exported as static files and served by GitHub Pages.

## Commands

You need Node.js 22. Run `npm ci` first, then:

| Command                         | What it does                                                                                   |
| ------------------------------- | ---------------------------------------------------------------------------------------------- |
| `npm run dev`                   | Dev server at http://localhost:3000 (without search, which needs a build)                      |
| `npm run build`                 | Exports the site to `out/`, with its redirects and search index                                |
| `npm run serve`                 | Serves `out/` as GitHub Pages does (`-- --port 4000` for another port)                         |
| `npm run lint`                  | ESLint                                                                                         |
| `npm run typecheck`             | TypeScript                                                                                     |
| `npm run format`                | Formats the code with Prettier; `npm run format:check` only checks it                          |
| `npm run seo:check`             | Checks titles, descriptions, social tags, sitemap, `robots.txt` and `llms.txt` in `out/`       |
| `npm run site:check`            | Checks the internal links, anchors, images and other assets in `out/`                          |
| `npm run test:e2e`              | Tests `out/` in three browsers (once before: `npx playwright install chromium webkit firefox`) |
| `npm run docs:version -- X.Y.Z` | Freezes the docs as a release                                                                  |

Pull requests run all of these checks except the browser tests.

## Structure

| Path                                     | Contents                                                                   |
| ---------------------------------------- | -------------------------------------------------------------------------- |
| `docs/`, `sidebars.json`                 | The unreleased docs and their sidebar                                      |
| `versioned_docs/`, `versioned_sidebars/` | The docs and sidebar of each release, listed in `versions.json`            |
| `blog/`                                  | Blog posts, and their authors in `authors.yml`                             |
| `public/`                                | Files served as they are: images and `CNAME`                               |
| `app/`                                   | Routes, including `sitemap.xml`, `robots.txt`, `llms.txt` and the 404 page |
| `components/`, `styles/`                 | React components and stylesheets                                           |
| `lib/`                                   | Reading content, rendering Markdown, metadata and site constants           |
| `scripts/`                               | Build steps and checks                                                     |

## Writing docs

Add a Markdown file to `docs/` and its path, without `.md`, to `sidebars.json`.
`docs/operations/hub.md` becomes `/docs/next/operations/hub`, and `/docs/operations/hub` with the
next release. To correct the docs of a release, edit its copy in `versioned_docs/` too.

```yaml
---
title: Run QueryFlux with Docker # page title
description: One or two sentences, 70 to 160 characters. # search results, social cards, llms.txt
sidebar_label: Docker # optional: shorter title for the sidebar
keywords: [docker, compose] # optional
draft: true # optional: not published
unlisted: true # optional: published, but kept out of the sidebar, search engines and llms.txt
---
```

Start the text with a `# Heading`. Besides GitHub-flavored Markdown you can use:

- Admonitions: `:::note`, `:::tip`, `:::info`, `:::warning`, `:::caution` and `:::danger`, with an
  optional title (`:::tip Good to know`), closed by `:::`.
- Code blocks with a language and an optional title: ` ```yaml title="config.yaml" `.
- `<DocCards>` with `<DocCard title="…" to="/docs/…">` for a grid of links.

Files are read as MDX, so close every HTML tag, and put `<` and `{` in backticks. Link to other docs
by file (`./docker.md`, `../studio.md#login`), so that the link stays within the docs version. The
build fails on a relative link to a page that doesn't exist, and `npm run site:check` finds other
broken links and anchors. Put images in `public/img/docs/` and refer to them as `/img/docs/name.png`.

"Last updated" is the date of the file's last commit. `content-dates.json` keeps an earlier date for
files whose last commit changed only titles, descriptions or formatting, until their next edit.

## Writing blog posts

Name the file `blog/YYYY-MM-DD-name.md`. The date in the name is the publication date.

```yaml
---
slug: offload-snowflake-queries # /blog/offload-snowflake-queries
title: Offload Snowflake queries without changing clients # at most 60 characters
description: One or two sentences, 70 to 160 characters.
authors: [amit] # keys of blog/authors.yml
tags: [Guides] # the first tag is the category on the blog index
keywords: [Snowflake, Trino, query routing] # at least three
image: img/blog/offload-snowflake-hero.jpg # cover in public/, a 1280×720 JPEG; /blog shows smaller copies
draft: true # optional: not published
---
```

A new author gets an entry in `blog/authors.yml`:

```yaml
dana: # the key used in "authors"
  name: Dana Levi
  title: Data engineer
  url: https://example.com/dana
  image_url: /img/authors/dana.jpg # a square photo in public/, or a full URL
```

Put `<!-- truncate -->` after the introduction: the text above it is the excerpt. Posts are added to
the blog index, tag pages, archive, RSS and Atom feeds, sitemap and `llms.txt` by themselves.

## Docs versions

| URL             | Docs                                     | Search engines |
| --------------- | ---------------------------------------- | -------------- |
| `/docs/…`       | Latest release, first in `versions.json` | indexed        |
| `/docs/X.Y.Z/…` | Older releases                           | noindex        |
| `/docs/next/…`  | Unreleased docs, from `docs/`            | noindex        |

The release workflow (`.github/workflows/release.yml`) runs `npm run docs:version` for every QueryFlux
release and commits the result, so you rarely need to run it yourself.

## Search

The navbar search runs in the browser on a [Pagefind](https://pagefind.app) index, which
`scripts/search-index.mjs` builds from the exported pages. It finds sections of docs pages in the
version being read, blog posts and the other pages.

## SEO

- Page metadata comes from the front matter through `lib/seo.ts`; structured data is in `lib/json-ld.ts`.
- A blog post's `description` is for search results. An optional `summary` replaces it on the blog index and in the feeds.
- `sitemap.xml` (`app/sitemap.ts`) and `llms.txt` (`app/llms.txt/route.ts`) are generated from the
  content. They list the latest docs and the posts, not drafts, unlisted pages or other versions.
- Each of those pages is also Markdown at its URL plus `.md`, and `llms-full.txt` has them all in one
  file (`lib/page-markdown.ts`). `/.well-known/agent-skills/` publishes the skill in `skills/` at the
  root of the repository, for `npx skills add https://queryflux.dev`.
- `robots.txt` blocks only the `.txt` data files. Pages kept out of search have a `noindex` tag, which
  crawlers can read only on pages they may visit.
- GitHub Pages has no server-side redirects, so `scripts/finish-export.mjs` writes small pages that lead
  from `/docs`, the root of each version, the number of the latest release (`/docs/X.Y.Z/…`) and moved
  docs to the right page. When you move or remove a doc, add it to `MOVED_DOCS` there.
- GitHub Pages answers unknown URLs with the 404 page. It sends visitors on to the right page when
  only the letter case, a trailing slash or `.html` was wrong (`app/not-found-redirect.tsx`).

## Analytics

Both services are off unless their public id is set when the site is built. The deploy workflow takes
the ids from the repository variables `OPENPANEL_CLIENT_ID` and `GA_MEASUREMENT_ID`.

| Variable                          | Service                            |
| --------------------------------- | ---------------------------------- |
| `NEXT_PUBLIC_OPENPANEL_CLIENT_ID` | [OpenPanel](https://openpanel.dev) |
| `NEXT_PUBLIC_GA_MEASUREMENT_ID`   | Google Analytics 4                 |

To try them locally, put the variables in `.env.local`. Never put the OpenPanel client secret there or in the workflow.

## Deployment

`.github/workflows/deploy-website.yml` builds, checks and deploys the site on every push to `main` that
changes `website/`, and once a night. It checks out the full git history, which the "last updated" and
sitemap dates are read from.

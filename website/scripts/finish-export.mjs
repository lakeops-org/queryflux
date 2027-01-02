#!/usr/bin/env node
// Runs after "next build", on out/. GitHub Pages has no server-side redirects, so old URLs get a
// small HTML page that sends visitors and search engines on:
//   - the root of each docs version    /docs, /docs/next, /docs/0.3.0
//   - the latest release by number     /docs/0.4.0/studio -> /docs/studio
//   - docs that moved                  see MOVED_DOCS
// Also moves the Markdown version of each page next to it (markdown/docs/intro.md -> docs/intro.md),
// and removes _not-found, a copy of the 404 page under a URL of its own, and static/, which Next.js
// copies although the site serves public/.
//
// Usage: node scripts/finish-export.mjs [--dir out]
import {
  cpSync,
  existsSync,
  mkdirSync,
  readFileSync,
  readdirSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import path from "node:path";
import { ORIGIN, SITE_DIR, exportDir } from "./lib/export.mjs";

/** Old doc -> new doc, in every version that has the new one and not the old one. */
const MOVED_DOCS = {
  "architecture/access-control": "access-control/overview",
  "operations/site-agent": "operations/worker-mode",
};

const dir = exportDir();
const [latest, ...older] = JSON.parse(readFileSync(path.join(SITE_DIR, "versions.json"), "utf8"));

/** Ids of the docs of one version, from the exported pages. */
function docIds(basePath) {
  return readdirSync(path.join(dir, basePath), { recursive: true, encoding: "utf8" })
    .map((file) => file.split(path.sep).join("/"))
    .filter((file) => file.endsWith(".html") && !/^(next|\d+\.\d+\.\d+)\//.test(file))
    .map((file) => file.replace(/\.html$/, ""));
}

function listRedirects() {
  const redirects = new Map();
  for (const version of ["", "/next", ...older.map((name) => `/${name}`)]) {
    const base = `/docs${version}`;
    const ids = docIds(base);
    redirects.set(`${base}/`, `${base}/intro`);
    const moved = Object.entries(MOVED_DOCS).filter(
      ([from, to]) => ids.includes(to) && !ids.includes(from)
    );
    for (const [from, to] of moved) redirects.set(`${base}/${from}`, `${base}/${to}`);
    if (version !== "") continue;
    redirects.set(`/docs/${latest}/`, "/docs/intro");
    for (const id of ids) redirects.set(`/docs/${latest}/${id}`, `/docs/${id}`);
    for (const [from, to] of moved) redirects.set(`/docs/${latest}/${from}`, `/docs/${to}`);
  }
  return redirects;
}

/**
 * The script keeps the query and the #anchor; the refresh is for browsers and crawlers without it.
 * The refresh comes first: in Safari the later of the two wins.
 */
const redirectPage = (to) => `<!DOCTYPE html>
<html lang="en">
  <head>
    <meta charset="utf-8">
    <title>This page has moved | QueryFlux</title>
    <link rel="canonical" href="${ORIGIN}${to}">
    <meta http-equiv="refresh" content="0; url=${to}">
    <script>location.replace("${to}" + location.search + location.hash)</script>
    <meta name="viewport" content="width=device-width, initial-scale=1">
  </head>
  <body>
    <p>This page has moved to <a href="${to}">${ORIGIN}${to}</a>.</p>
  </body>
</html>
`;

const redirects = listRedirects();
for (const [from, to] of redirects) {
  // "/docs/" is a folder of pages, so its page is the folder's index.
  const file = path.join(dir, from.endsWith("/") ? `${from}index.html` : `${from}.html`);
  if (existsSync(file)) throw new Error(`${from} is a page, it cannot redirect to ${to}`);
  mkdirSync(path.dirname(file), { recursive: true });
  writeFileSync(file, redirectPage(to));
}

cpSync(path.join(dir, "markdown"), dir, { recursive: true });
rmSync(path.join(dir, "markdown"), { recursive: true });

for (const name of ["_not-found", "_not-found.html", "_not-found.txt", "static"]) {
  rmSync(path.join(dir, name), { recursive: true, force: true });
}
console.log(`✓ ${redirects.size} redirects`);

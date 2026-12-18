#!/usr/bin/env node
// Serves the exported site's CSS as one stylesheet, the way Docusaurus did.
//
// Docusaurus shipped all CSS in one file, and its minifier
// (postcss-sort-media-queries, same version here) moved every @media block to
// the end, grouped and sorted. So a media rule beat any normal rule of the same
// specificity from any file. Next.js splits CSS into per-route chunks in source
// order, where a CSS module loaded after Infima beats Infima's media rules
// instead. The site's look depends on the old cascade, so after `next build`:
//
//   1. every CSS chunk is concatenated, in the order pages load them (global
//      styles first, then component and page modules, as in the old bundle),
//   2. the media queries are sorted to the end exactly as Docusaurus did,
//   3. the result is written to _next/static/css/site.<hash>.css and linked
//      first in every page's <head>,
//   4. the chunks are emptied. Their <link>s stay, so React finds the
//      stylesheets it expects on hydration and client-side navigation, but they
//      add no rules.
//
// `next dev` serves the chunks as they are, so check the cascade on a build.
//
// Usage: node scripts/css-bundle.mjs [--out out]
import { createHash } from "node:crypto";
import { mkdirSync, readdirSync, readFileSync, statSync, writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import postcss from "postcss";
import sortMediaQueries from "postcss-sort-media-queries";

const here = path.dirname(fileURLToPath(import.meta.url));
const siteDir = path.resolve(here, "..");
const args = process.argv.slice(2);
const outDir = path.resolve(
  siteDir,
  args.includes("--out") ? args[args.indexOf("--out") + 1] : "out"
);

const STYLESHEET =
  /<link rel="stylesheet" href="(\/_next\/static\/chunks\/[^"]+\.css)" data-precedence="next"\/>/g;
const BUNDLE_MARK = "/_next/static/css/site.";

function walkHtml(dir, out = []) {
  for (const name of readdirSync(dir)) {
    const abs = path.join(dir, name);
    if (statSync(abs).isDirectory()) {
      if (path.relative(outDir, abs) === "_next") continue;
      walkHtml(abs, out);
    } else if (name.endsWith(".html")) out.push(abs);
  }
  return out;
}

// Home page first, then the rest in a stable order.
const pages = walkHtml(outDir).sort((a, b) => {
  const rank = (f) => (path.relative(outDir, f) === "index.html" ? "" : path.relative(outDir, f));
  return rank(a).localeCompare(rank(b));
});

const order = [];
for (const file of pages) {
  const html = readFileSync(file, "utf8");
  if (html.includes(BUNDLE_MARK)) {
    console.error(
      `✗ ${path.relative(outDir, file)} already links a CSS bundle: rebuild before bundling`
    );
    process.exit(1);
  }
  for (const [, href] of html.matchAll(STYLESHEET)) if (!order.includes(href)) order.push(href);
}
if (order.length === 0) {
  console.error("✗ no CSS chunks linked from the exported pages");
  process.exit(1);
}

const chunkPath = (href) => path.join(outDir, href);
const source = order.map((href) => readFileSync(chunkPath(href), "utf8")).join("\n");
const result = await postcss([sortMediaQueries()]).process(source, { from: undefined });
const css = result.css;
const hash = createHash("sha256").update(css).digest("hex").slice(0, 16);
const bundleHref = `${BUNDLE_MARK}${hash}.css`;
mkdirSync(path.dirname(path.join(outDir, bundleHref)), { recursive: true });
writeFileSync(path.join(outDir, bundleHref), css);

const bundleLink = `<link rel="stylesheet" href="${bundleHref}" data-precedence="next"/>`;
for (const file of pages) {
  const html = readFileSync(file, "utf8");
  const first = html.search(STYLESHEET);
  if (first === -1) {
    console.error(`✗ ${path.relative(outDir, file)} links no CSS`);
    process.exit(1);
  }
  writeFileSync(file, html.slice(0, first) + bundleLink + html.slice(first));
}
for (const href of order) {
  writeFileSync(
    chunkPath(href),
    `/* Its rules are in ${bundleHref} (scripts/css-bundle.mjs). */\n`
  );
}

console.log(
  `✓ ${order.length} CSS chunks → ${bundleHref} (${(css.length / 1024).toFixed(1)} KiB), linked from ${pages.length} pages`
);

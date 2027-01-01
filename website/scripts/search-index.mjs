#!/usr/bin/env node
// Builds the Pagefind index that the navbar search reads (/pagefind/pagefind.js) from the
// exported pages. Search results are page sections, filtered by "section" and, for docs, "version":
//   - docs: every docs page, one section per h1-h3; version is "current" for /docs/next,
//     else the release
//   - blog: the posts, one section per h1-h3; not the list, tag, archive and author pages
//   - page: every other page except the 404 page, as one section
//
// Usage: node scripts/search-index.mjs [--dir out]
import { readFileSync, rmSync } from "node:fs";
import path from "node:path";
import * as pagefind from "pagefind";
import { SITE_DIR, exportDir, readPages } from "./lib/export.mjs";

const versions = JSON.parse(readFileSync(path.join(SITE_DIR, "versions.json"), "utf8"));

/** The filters of a page, or null for a page that search leaves out. */
function classify(route) {
  if (route === "/404") return null;
  const [, top, second] = route.split("/");
  if (top === "docs") {
    if (second === "next") return { section: "docs", version: "current" };
    return { section: "docs", version: versions.includes(second) ? second : versions[0] };
  }
  if (top === "blog") {
    const isPost = second && !["archive", "authors", "tags"].includes(second);
    return isPost ? { section: "blog" } : null;
  }
  return { section: "page" };
}

const escape = (s) =>
  s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");

/** A page reduced to its title and text, as HTML for Pagefind; null if it has no content. */
function indexableHtml($, filters) {
  const text = (el) => $(el).text().replace(/\s+/g, " ").trim();
  $("script, style, noscript, svg, a.hash-link, a[aria-hidden=true]").remove();
  $("br").replaceWith(" "); // "endpoint.<br>Every" reads as two words, not one

  let title;
  let body;
  if (filters.section === "page") {
    const $main = $("main").first();
    title = text($("h1").first()) || text($("title").first());
    $main.find("h1, h2, h3, h4, h5, h6").removeAttr("id"); // one section per page
    body = $main.html();
  } else {
    const $article = $("article").first();
    const $content = $article.find(".markdown").first();
    title = text($article.find("h1").first());
    $content.find("button").remove(); // copy and word wrap buttons of code blocks
    $content.find("h4, h5, h6").removeAttr("id"); // sections start at h1-h3 only
    $content.find("header").each((_, el) => void $(el).replaceWith($(el).contents()));
    // The title opens the first section, without the id of its heading, followed by the tags.
    $content.find("h1").first().remove();
    const tags = $article.find("footer a[rel=tag]").toArray().map(text).join(" ");
    body = `<h1>${escape(title)}</h1><p>${escape(tags)}</p>${$content.html() ?? ""}`;
    if (!$content.length) return null;
  }
  if (!title || !body) return null;

  const filterTags = Object.entries(filters).map(
    ([name, value]) => `<meta data-pagefind-filter="${name}[content]" content="${escape(value)}">`
  );
  return (
    `<!DOCTYPE html><html lang="en"><head>` +
    `<meta data-pagefind-meta="title[content]" content="${escape(title)}">${filterTags.join("")}` +
    `</head><body><main data-pagefind-body>${body}</main></body></html>`
  );
}

const dir = exportDir();
const check = ({ errors }, what) => {
  if (errors.length) throw new Error(`${what}: ${errors.join("; ")}`);
};
const created = await pagefind.createIndex({ forceLanguage: "en" });
check(created, "pagefind");
const { index } = created;

let count = 0;
for (const { file, route, $ } of readPages(dir)) {
  const filters = classify(route);
  if (!filters) continue;
  const content = indexableHtml($, filters);
  if (!content) throw new Error(`${file}: no content to index`);
  check(await index.addHTMLFile({ url: route, content }), file);
  count++;
}

const outputPath = path.join(dir, "pagefind");
rmSync(outputPath, { recursive: true, force: true });
check(await index.writeFiles({ outputPath }), "pagefind");
await pagefind.close();
console.log(`✓ search index of ${count} pages`);

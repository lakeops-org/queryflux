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
function indexableHtml(document, filters) {
  const text = (el) => (el?.text ?? "").replace(/\s+/g, " ").trim();
  const each = (root, selector, edit) => root?.querySelectorAll(selector).forEach(edit);
  const remove = (el) => el.remove();
  const removeId = (el) => el.removeAttribute("id");
  each(document, "script, style, noscript, svg, a.hash-link, a[aria-hidden=true]", remove);
  // "endpoint.<br>Every" reads as two words, not one
  each(document, "br", (el) => el.replaceWith(" "));

  let title;
  let body;
  if (filters.section === "page") {
    const main = document.querySelector("main");
    title = text(document.querySelector("h1")) || text(document.querySelector("title"));
    each(main, "h1, h2, h3, h4, h5, h6", removeId); // one section per page
    body = main?.innerHTML;
  } else {
    const article = document.querySelector("article");
    const content = article?.querySelector(".markdown");
    if (!content) return null;
    title = text(article.querySelector("h1"));
    each(content, "button", remove); // copy and word wrap buttons of code blocks
    each(content, "h4, h5, h6", removeId); // sections start at h1-h3 only
    each(content, "header", (el) => el.replaceWith(...el.childNodes));
    // The title opens the first section, without the id of its heading, followed by the tags.
    content.querySelector("h1")?.remove();
    const tags = article.querySelectorAll("footer a[rel=tag]").map(text).join(" ");
    body = `<h1>${escape(title)}</h1><p>${escape(tags)}</p>${content.innerHTML}`;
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
for (const { file, route, document } of readPages(dir)) {
  const filters = classify(route);
  if (!filters) continue;
  const content = indexableHtml(document, filters);
  if (!content) throw new Error(`${file}: no content to index`);
  check(await index.addHTMLFile({ url: route, content }), file);
  count++;
}

const outputPath = path.join(dir, "pagefind");
rmSync(outputPath, { recursive: true, force: true });
check(await index.writeFiles({ outputPath }), "pagefind");
await pagefind.close();
console.log(`✓ search index of ${count} pages`);

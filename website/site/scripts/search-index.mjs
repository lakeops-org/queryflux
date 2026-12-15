#!/usr/bin/env node
// Builds the Pagefind search index the navbar search reads (/pagefind/pagefind.js).
//
// It indexes the same pages, split into the same sections, as the old
// @cmfcmf/docusaurus-search-local index:
//   - docs:  every page under /docs except tag pages, one section per h1-h3,
//            filtered by docs version ("current" for /docs/next, else the release)
//   - blog:  blog posts only (not the list, tag, archive or author pages),
//            one section per h1-h3
//   - page:  every other page except the 404 page, one section with the text of <main>
// Each page is reduced in memory to the text the old index used; files on disk
// are never changed.
//
// Usage: node scripts/search-index.mjs [--dir ../build]
import { existsSync, readFileSync, readdirSync, rmSync, statSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import * as cheerio from "cheerio";
import * as pagefind from "pagefind";

const here = path.dirname(fileURLToPath(import.meta.url));
const siteDir = path.resolve(here, "..");
const args = process.argv.slice(2);
const opt = (n, d) => (args.includes(n) ? args[args.indexOf(n) + 1] : d);
const buildDir = path.resolve(siteDir, opt("--dir", "../build"));
const outputPath = path.join(buildDir, "pagefind");
const versions = JSON.parse(readFileSync(path.resolve(siteDir, "../versions.json"), "utf8"));
const latestVersion = versions[0];

const SKIP_DIRS = new Set(["_next", "assets", "img", "pagefind"]);
const isFinderDuplicate = (name) => / \d+(\.[^.]+)?$/.test(name);

function walkHtml(dir, out = []) {
  for (const name of readdirSync(dir)) {
    if (isFinderDuplicate(name)) continue;
    const abs = path.join(dir, name);
    if (statSync(abs).isDirectory()) {
      if (dir === buildDir && SKIP_DIRS.has(name)) continue;
      walkHtml(abs, out);
    } else if (name.endsWith(".html")) out.push(abs);
  }
  return out;
}

const matchesPrefix = (route, prefix) => route === prefix || route.startsWith(`${prefix}/`);

/** Classifies a route ("docs/intro", "" for the home page) the way the old index did. */
export function classify(route) {
  if (route === "404" || route === "_not-found") return null;
  if (matchesPrefix(route, "docs")) {
    if (matchesPrefix(route, "docs/tags")) return null;
    const first = route.split("/")[1];
    if (first === "next") return { section: "docs", version: "current" };
    if (versions.includes(first) && first !== latestVersion) {
      if (matchesPrefix(route, `docs/${first}/tags`)) return null;
      return { section: "docs", version: first };
    }
    return { section: "docs", version: latestVersion };
  }
  if (matchesPrefix(route, "blog")) {
    if (route === "blog" || matchesPrefix(route, "blog/tags")) return null;
    if (["blog/archive", "blog/authors"].includes(route) || matchesPrefix(route, "blog/page")) {
      return null; // list pages: no post <article>, so the old index held nothing for them
    }
    return { section: "blog" };
  }
  return { section: "page" };
}

const text = ($, el) => $(el).text().replace(/\s+/g, " ").trim();
const escape = (s) =>
  s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");

/** The page reduced to what the old index read, as HTML Pagefind can index. */
export function indexableHtml(html, kind) {
  const $ = cheerio.load(html);
  $("script, style, noscript, svg").remove();
  $("br").replaceWith(" "); // "endpoint.<br>Every" reads as two words, not one
  $("a.hash-link, a[aria-hidden=true]").remove();
  $("div[class^=codeBlockContent_] button").remove();

  let title;
  let body;
  if (kind.section === "page") {
    title = text($, $("h1").first()) || text($, $("title").first());
    const $main = $("main").first();
    if (!$main.length) return null;
    $main.find("h1, h2, h3, h4, h5, h6").removeAttr("id"); // one section per page
    body = $main.html() ?? "";
  } else {
    const $article = $("article").first();
    if (!$article.length) return null;
    title = text($, $article.find("h1").first());
    if (!title) return null;
    $article
      .find("span.badge")
      .filter((_, el) => text($, el).startsWith("Version:"))
      .remove();
    const tags = $article
      .find("footer ul[class^=tags_] li")
      .map((_, el) => text($, el))
      .toArray();
    const $markdown = $article.find(".markdown").first();
    $markdown.find("h4, h5, h6").removeAttr("id"); // sections start at h1-h3 only
    $markdown.find("header").each((_, el) => {
      $(el).replaceWith($(el).html() ?? "");
    });
    // The page title opens the first section; the title heading itself has no id.
    $markdown.find("h1").first().remove();
    body =
      `<h1>${escape(title)}</h1>` +
      (tags.length ? `<p>${escape(tags.join(" "))}</p>` : "") +
      ($markdown.html() ?? "");
  }

  const filters = [`<meta data-pagefind-filter="section[content]" content="${kind.section}">`];
  if (kind.version) {
    filters.push(
      `<meta data-pagefind-filter="version[content]" content="${escape(kind.version)}">`
    );
  }
  return (
    `<!DOCTYPE html><html lang="en"><head>` +
    `<meta data-pagefind-meta="title[content]" content="${escape(title)}">${filters.join("")}` +
    `</head><body><main data-pagefind-body>${body}</main></body></html>`
  );
}

async function main() {
  if (!existsSync(buildDir)) {
    console.error(`✗ missing build folder: ${buildDir}`);
    process.exit(1);
  }
  const { index, errors } = await pagefind.createIndex({ forceLanguage: "en" });
  if (!index) throw new Error(`pagefind: ${errors.join("; ")}`);

  const counts = {};
  for (const file of walkHtml(buildDir)) {
    const rel = path.relative(buildDir, file).split(path.sep).join("/");
    const route = rel === "index.html" ? "" : rel.replace(/(\/index)?\.html$/, "");
    const kind = classify(route);
    if (!kind) continue;
    const content = indexableHtml(readFileSync(file, "utf8"), kind);
    if (!content) {
      console.error(`✗ no indexable content in ${rel}`);
      process.exit(1);
    }
    const res = await index.addHTMLFile({ url: `/${route}`, content });
    if (res.errors.length) throw new Error(`pagefind ${rel}: ${res.errors.join("; ")}`);
    const key = kind.version ? `${kind.section} ${kind.version}` : kind.section;
    counts[key] = (counts[key] ?? 0) + 1;
  }

  rmSync(outputPath, { recursive: true, force: true });
  const written = await index.writeFiles({ outputPath });
  if (written.errors.length) throw new Error(`pagefind: ${written.errors.join("; ")}`);
  await pagefind.close();
  const total = Object.values(counts).reduce((a, b) => a + b, 0);
  console.log(`✓ indexed ${total} pages into ${path.relative(process.cwd(), outputPath)}`);
  for (const [k, v] of Object.entries(counts).sort()) console.log(`  ${k}: ${v}`);
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  main().catch((err) => {
    console.error(err);
    process.exit(1);
  });
}

#!/usr/bin/env node
// Builds a JSON inventory of a static site build: every route, what each page
// tells search engines and readers, and the site files next to it.
//
// The inventory is framework-agnostic: it reads the built HTML only, so the
// Docusaurus baseline and the Next.js export can be compared field by field
// (see compare.mjs).
//
// Usage: node scripts/parity/inventory.mjs <buildDir> <out.json>
import { readFileSync, readdirSync, statSync, writeFileSync, existsSync } from "node:fs";
import path from "node:path";
import * as cheerio from "cheerio";

const SITE = "https://queryflux.dev";

// Folders holding hashed framework bundles: their names change every build.
const BUNDLE_DIRS = new Set(["assets", "_next", "pagefind"]);
const SITE_FILES = [
  "sitemap.xml",
  "robots.txt",
  "llms.txt",
  "llms-full.txt",
  "CNAME",
  ".nojekyll",
  "blog/rss.xml",
  "blog/atom.xml",
];

function walk(dir, base = dir, out = []) {
  for (const name of readdirSync(dir)) {
    const abs = path.join(dir, name);
    const rel = path.relative(base, abs);
    const st = statSync(abs);
    if (st.isDirectory()) {
      if (dir === base && BUNDLE_DIRS.has(name)) continue;
      // Finder duplicates such as "docs 2" are local noise, never deployed content.
      if (/ \d+(\.[^/]*)?$/.test(name)) continue;
      walk(abs, base, out);
    } else if (!/ \d+(\.[^/]*)?$/.test(name)) {
      out.push(rel.split(path.sep).join("/"));
    }
  }
  return out;
}

/** The URL GitHub Pages serves a built file at. */
export function routeOf(relFile) {
  if (relFile === "index.html") return "/";
  if (relFile.endsWith("/index.html")) return `/${relFile.slice(0, -"index.html".length)}`;
  return `/${relFile.replace(/\.html$/, "")}`;
}

const norm = (s) => (s || "").replace(/\s+/g, " ").trim();

/** Visible text of the main content, used to prove copy did not change. */
function contentText($) {
  for (const sel of [".theme-doc-markdown", "article", "main", "body"]) {
    const el = $(sel).first();
    if (el.length) {
      const clone = el.clone();
      clone
        .find('script, style, noscript, template, [aria-hidden="true"], .hash-link, button')
        .remove();
      return { selector: sel, text: norm(clone.text()) };
    }
  }
  return { selector: null, text: "" };
}

function pageInventory(html, route) {
  const $ = cheerio.load(html);
  const meta = [];
  $("head meta").each((_, el) => {
    const a = el.attribs;
    const key = a.name
      ? `name:${a.name}`
      : a.property
        ? `property:${a.property}`
        : a["http-equiv"]
          ? `http-equiv:${a["http-equiv"]}`
          : a.charset
            ? "charset"
            : a.itemprop
              ? `itemprop:${a.itemprop}`
              : null;
    if (!key) return;
    meta.push([key, a.content ?? a.charset ?? ""]);
  });
  const links = [];
  $("head link").each((_, el) => {
    const a = el.attribs;
    links.push({
      rel: a.rel || "",
      href: a.href || "",
      type: a.type || "",
      hreflang: a.hreflang || "",
      title: a.title || "",
      sizes: a.sizes || "",
    });
  });
  const jsonld = [];
  $('script[type="application/ld+json"]').each((_, el) => {
    const raw = $(el).text();
    try {
      jsonld.push(JSON.parse(raw));
    } catch {
      jsonld.push({ __unparseable: raw });
    }
  });
  const headings = [];
  $("h1, h2, h3, h4, h5, h6").each((_, el) => {
    const $el = $(el);
    const clone = $el.clone();
    clone.find('.hash-link, [aria-hidden="true"]').remove();
    headings.push({
      level: Number(el.tagName[1]),
      id: el.attribs.id || "",
      text: norm(clone.text()),
    });
  });
  const ids = [];
  $("body [id]").each((_, el) => ids.push(el.attribs.id));
  const hrefs = new Set();
  $("body a[href]").each((_, el) => hrefs.add(el.attribs.href));
  const images = new Set();
  $("body img[src]").each((_, el) => images.add(el.attribs.src));
  const html$ = $("html");
  return {
    route,
    title: $("head title")
      .map((_, el) => norm($(el).text()))
      .get(),
    lang: html$.attr("lang") || "",
    meta: meta.sort((x, y) => (x[0] + x[1]).localeCompare(y[0] + y[1])),
    links,
    jsonld,
    headings,
    ids,
    hrefs: [...hrefs].sort(),
    images: [...images].sort(),
    content: contentText($),
  };
}

function parseSitemap(xml) {
  const $ = cheerio.load(xml, { xmlMode: true });
  return $("url")
    .map((_, el) => ({
      loc: $(el).find("loc").text().trim(),
      lastmod: $(el).find("lastmod").text().trim(),
      changefreq: $(el).find("changefreq").text().trim(),
      priority: $(el).find("priority").text().trim(),
    }))
    .get();
}

export function buildInventory(dir) {
  const files = walk(dir).sort();
  const pages = {};
  for (const f of files) {
    if (!f.endsWith(".html")) continue;
    const route = routeOf(f);
    pages[route] = { file: f, ...pageInventory(readFileSync(path.join(dir, f), "utf8"), route) };
  }
  const siteFiles = {};
  for (const f of SITE_FILES) {
    const p = path.join(dir, f);
    if (existsSync(p)) siteFiles[f] = readFileSync(p, "utf8");
  }
  return {
    site: SITE,
    files: files.filter((f) => !f.endsWith(".html")),
    pages,
    sitemap: siteFiles["sitemap.xml"] ? parseSitemap(siteFiles["sitemap.xml"]) : null,
    siteFiles,
  };
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const [dir, out] = process.argv.slice(2);
  if (!dir || !out) {
    console.error("Usage: inventory.mjs <buildDir> <out.json>");
    process.exit(2);
  }
  const inv = buildInventory(dir);
  writeFileSync(out, JSON.stringify(inv, null, 1));
  console.log(
    `${Object.keys(inv.pages).length} pages, ${inv.files.length} other files, ${inv.sitemap?.length ?? 0} sitemap URLs -> ${out}`
  );
}

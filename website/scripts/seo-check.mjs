#!/usr/bin/env node
// Checks what search engines and social networks read:
//   - each page's title, description, canonical, robots, og:* and twitter:* tags, h1, favicon,
//     social image and structured data
//   - that sitemap.xml, robots.txt and llms.txt agree with the pages' robots tags
//   - the front matter of blog posts
//
// Usage: node scripts/seo-check.mjs [--dir out]
import { existsSync, readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import sharp from "sharp";
import { ORIGIN, SITE_DIR, exportDir, finish, parseMarkup, readPages } from "./lib/export.mjs";
import { parseFrontMatter } from "../lib/content/front-matter.mjs";

const TITLE_MAX = 70; // with " | QueryFlux"
const POST_TITLE_MAX = 60; // without it
const DESCRIPTION = { min: 70, max: 160 };
const SOCIAL_IMAGE_MIN_WIDTH = 1200; // for large cards
const FAVICON_MIN_SIZE = 48; // Google shows square icons of at least this size

const dir = exportDir();
const problems = [];
const fail = (where, message) => problems.push(`${where}: ${message}`);

/** Type, width and height of a PNG or JPEG file; null if it is missing or something else. */
async function readImage(file) {
  if (!existsSync(file)) return null;
  const { format, width, height } = await sharp(file)
    .metadata()
    .catch(() => ({}));
  return format === "png" || format === "jpeg" ? { type: `image/${format}`, width, height } : null;
}

const siteFile = (url) => path.join(dir, decodeURI(new URL(url, ORIGIN).pathname));

function checkLength(where, label, text, { min = 1, max }) {
  if (text.length < min || text.length > max) {
    fail(where, `${label} has ${text.length} characters (want ${min}–${max})`);
  }
}

async function checkSocialImage(route, meta) {
  const url = meta("og:image");
  if (!url?.startsWith(`${ORIGIN}/`)) return fail(route, `og:image is not on ${ORIGIN}: ${url}`);
  if (meta("twitter:image") !== url) fail(route, "twitter:image differs from og:image");
  const image = await readImage(siteFile(url));
  if (!image) return fail(route, `og:image is missing or not a PNG or JPEG: ${url}`);
  const declared = `${meta("og:image:type")} ${meta("og:image:width")}×${meta("og:image:height")}`;
  const actual = `${image.type} ${image.width}×${image.height}`;
  if (declared !== actual) fail(route, `og:image is declared as ${declared} but is ${actual}`);
  if (image.width < SOCIAL_IMAGE_MIN_WIDTH) {
    fail(route, `og:image is ${image.width}px wide (want ${SOCIAL_IMAGE_MIN_WIDTH} or more)`);
  }
}

/** Checks one page's head and returns what the site-wide checks need. */
async function checkPage({ route, document }) {
  const url = ORIGIN + route;
  const all = (selector) => document.querySelectorAll(selector);
  const metaTags = (name) => all(`meta[name="${name}"], meta[property="${name}"]`);
  const meta = (name) => metaTags(name)[0]?.getAttribute("content");
  const noindex = /\bnoindex\b/.test(meta("robots") ?? "");

  // Tags every page has exactly once.
  const canonicals = all('link[rel="canonical"]');
  const required = {
    title: all("head > title"),
    canonical: canonicals,
    favicon: all('link[rel="icon"]'),
    ...Object.fromEntries(
      ["description", "robots", "viewport", "og:title", "og:url", "og:image", "twitter:card"].map(
        (name) => [name, metaTags(name)]
      )
    ),
  };
  for (const [name, tags] of Object.entries(required)) {
    if (tags.length !== 1) fail(route, `expected one ${name} tag, found ${tags.length}`);
  }
  const socialTags = all('meta[property^="og:"], meta[name^="twitter:"]').map(
    (el) => el.getAttribute("property") ?? el.getAttribute("name")
  );
  for (const name of new Set(socialTags.filter((tag, i) => socialTags.indexOf(tag) !== i))) {
    if (!(name in required)) fail(route, `more than one ${name} tag`);
  }
  if (metaTags("googlebot").length) fail(route, "a googlebot tag can contradict the robots tag");
  for (const el of all('script[type="application/ld+json"]')) {
    try {
      JSON.parse(el.rawText);
    } catch {
      fail(route, "structured data is not valid JSON");
    }
  }

  const canonical = canonicals[0]?.getAttribute("href") ?? "";
  if (!canonical.startsWith(`${ORIGIN}/`)) fail(route, `canonical is not on ${ORIGIN}`);
  if (meta("og:url") !== canonical) fail(route, "og:url differs from the canonical");

  const title = required.title[0]?.text ?? "";
  const description = meta("description") ?? "";
  // The unreleased docs are noindex, but become the indexed ones with the next release.
  if (!noindex || route.startsWith("/docs/next/")) {
    const headings = all("h1").length;
    if (headings !== 1) fail(route, `expected one h1, found ${headings}`);
    checkLength(route, "title", title, { max: TITLE_MAX });
    checkLength(route, "description", description, DESCRIPTION);
  }
  if (!noindex) {
    if (canonical !== url) fail(route, `canonical is ${canonical}`);
    if (!meta("og:description")) fail(route, "no og:description");
    await checkSocialImage(route, meta);
  }
  return {
    route,
    url,
    noindex,
    title,
    description,
    icon: required.favicon[0]?.getAttribute("href"),
  };
}

const isArticle = ({ route }) =>
  route.startsWith("/docs/") || /^\/blog\/(?!tags$|archive$|authors$)[^/]+$/.test(route);

const pages = await Promise.all(
  readPages(dir)
    .filter(({ route }) => route !== "/404")
    .map(checkPage)
);
const indexable = pages.filter((page) => !page.noindex);
const byUrl = new Map(pages.map((page) => [page.url, page]));

// No two indexable pages share a title or description. The unreleased docs are compared among
// themselves, so that a repeated one fails here and not in the next release.
for (const group of [indexable, pages.filter(({ route }) => route.startsWith("/docs/next/"))]) {
  for (const field of ["title", "description"]) {
    const seen = new Map();
    for (const page of group) {
      const first = seen.get(page[field]);
      if (first) fail(page.route, `same ${field} as ${first}`);
      else seen.set(page[field], page.route);
    }
  }
}

for (const icon of new Set(pages.map((page) => page.icon).filter(Boolean))) {
  const image = await readImage(siteFile(icon));
  if (!image || image.width !== image.height || image.width < FAVICON_MIN_SIZE) {
    fail(icon, `the favicon must be a square image of at least ${FAVICON_MIN_SIZE}px`);
  }
}

// sitemap.xml and llms.txt list exactly the indexable pages.
const readText = (name) => {
  const file = path.join(dir, name);
  if (existsSync(file)) return readFileSync(file, "utf8");
  fail(`/${name}`, "missing");
  return "";
};
const sitemap = new Map(
  parseMarkup(readText("sitemap.xml"))
    .querySelectorAll("url")
    .map((el) => ["loc", "lastmod"].map((name) => el.querySelector(name)?.text ?? ""))
);
const llmsLinks = new Set(readText("llms.txt").match(/(?<=\]\()https:\/\/queryflux\.dev[^)]*/g));
const today = new Date().toISOString().slice(0, 10);

for (const [name, urls] of [
  ["/sitemap.xml", [...sitemap.keys()]],
  ["/llms.txt", [...llmsLinks]],
]) {
  for (const url of urls) {
    if (!byUrl.has(url)) fail(name, `${url} is not a page`);
    else if (byUrl.get(url).noindex) fail(name, `${url} is noindex`);
  }
}
for (const page of indexable) {
  if (!sitemap.has(page.url)) fail("/sitemap.xml", `${page.url} is missing`);
  if (!isArticle(page)) continue;
  if (!llmsLinks.has(page.url)) fail("/llms.txt", `${page.url} is missing`);
  const lastmod = sitemap.get(page.url);
  if (!/^\d{4}-\d{2}-\d{2}$/.test(lastmod) || lastmod > today) {
    fail("/sitemap.xml", `${page.url} has the date "${lastmod}" (want a date up to today)`);
  }
}

const robots = readText("robots.txt");
if (/^Disallow:\s*(?!\/\*\.txt$)\S/m.test(robots)) {
  fail("/robots.txt", "blocks pages; use a noindex tag, which crawlers must be able to read");
}
if (!robots.includes(`\nSitemap: ${ORIGIN}/sitemap.xml\n`)) fail("/robots.txt", "no Sitemap line");

for (const name of readdirSync(path.join(SITE_DIR, "blog")).filter((f) => /\.mdx?$/.test(f))) {
  const post = parseFrontMatter(readFileSync(path.join(SITE_DIR, "blog", name), "utf8")).data;
  const where = `blog/${name}`;
  checkLength(where, "title", post.title ?? "", { max: POST_TITLE_MAX });
  checkLength(where, "description", post.description ?? "", DESCRIPTION);
  if (!post.image || !existsSync(path.join(SITE_DIR, "public", post.image))) {
    fail(where, "image is not a file in public/");
  }
  if (!(post.keywords?.length >= 3)) fail(where, "needs at least three keywords");
}

finish(
  problems,
  `Checked ${pages.length} pages: ${indexable.length} indexable, ` +
    `${pages.length - indexable.length} noindex, ${sitemap.size} in the sitemap.`
);

#!/usr/bin/env node
// Static checks of a built site (the merged build by default), with GitHub
// Pages URL resolution. Each problem is compared with the baseline: problems
// the baseline also has are listed as pre-existing; only new ones fail.
//
//   head      one title, description, canonical, robots, og:* and twitter:* tag
//             per page; canonical and og:url absolute and on queryflux.dev
//   links     every internal href/src (a, link, script, img, source, meta
//             og/twitter images) resolves, and every #fragment exists
//   images    og:image files exist with the declared type, width and height
//   sitemap   byte-identical to the baseline; every URL is served (200), is
//             its page's canonical and is not noindex
//   robots    robots.txt byte-identical; it allows crawling and names the sitemap
//   feeds     RSS/Atom byte-identical, every item link is served
//   llms      llms.txt and llms-full.txt byte-identical, every link is served
//   urls      /x, /x/, /x.html and /x/index.html resolve (status, redirect,
//             file) exactly as in the baseline, for every page
//
// With --no-baseline (CI, where there is no baseline build) every problem
// fails and the comparisons with the baseline (files, URL variants) are skipped.
//
// Usage: node scripts/e2e/site-check.mjs [--dir ../build] [--base .parity/baseline-build] [--no-baseline]
import { existsSync, readdirSync, readFileSync, statSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import * as cheerio from "cheerio";
import { resolveGithubPages } from "../parity/serve.mjs";

const siteDir = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");
const args = process.argv.slice(2);
const opt = (n, d) => (args.includes(n) ? args[args.indexOf(n) + 1] : d);
const candDir = path.resolve(siteDir, opt("--dir", "../build"));
const baseDir = path.resolve(siteDir, opt("--base", ".parity/baseline-build"));
const ORIGIN = "https://queryflux.dev";

const isFinderDuplicate = (name) => / \d+(\.[^.]+)?$/.test(name);
const SKIP_DIRS = new Set(["_next", "assets", "pagefind", "img"]);

function walkHtml(root, dir = root, out = []) {
  for (const name of readdirSync(dir)) {
    if (isFinderDuplicate(name)) continue;
    const abs = path.join(dir, name);
    if (statSync(abs).isDirectory()) {
      if (dir === root && SKIP_DIRS.has(name)) continue;
      walkHtml(root, abs, out);
    } else if (name.endsWith(".html") && !(dir === root && name === "_not-found.html")) {
      out.push(path.relative(root, abs).split(path.sep).join("/"));
    }
  }
  return out.sort();
}
const routeOf = (rel) => (rel === "index.html" ? "/" : `/${rel.replace(/(\/index)?\.html$/, "")}`);

/** Image size from PNG, JPEG, GIF or WebP bytes. */
function imageSize(buf) {
  if (buf.slice(0, 8).toString("hex") === "89504e470d0a1a0a") {
    return { type: "image/png", width: buf.readUInt32BE(16), height: buf.readUInt32BE(20) };
  }
  if (buf[0] === 0xff && buf[1] === 0xd8) {
    let i = 2;
    while (i < buf.length) {
      if (buf[i] !== 0xff) return null;
      const marker = buf[i + 1];
      const len = buf.readUInt16BE(i + 2);
      if (marker >= 0xc0 && marker <= 0xcf && ![0xc4, 0xc8, 0xcc].includes(marker)) {
        return {
          type: "image/jpeg",
          height: buf.readUInt16BE(i + 5),
          width: buf.readUInt16BE(i + 7),
        };
      }
      i += 2 + len;
    }
    return null;
  }
  if (buf.slice(0, 4).toString() === "GIF8") {
    return { type: "image/gif", width: buf.readUInt16LE(6), height: buf.readUInt16LE(8) };
  }
  if (buf.slice(0, 4).toString() === "RIFF" && buf.slice(8, 12).toString() === "WEBP") {
    return { type: "image/webp" };
  }
  return null;
}

function check(root) {
  const problems = new Set();
  const add = (kind, where, msg) => problems.add(`${kind} | ${where} | ${msg}`);
  const pages = walkHtml(root);
  const docs = new Map(); // rel -> cheerio
  const idsOf = new Map(); // file abs path -> Set(ids)
  const load = (abs) => {
    const rel = path.relative(root, abs).split(path.sep).join("/");
    if (!docs.has(rel)) docs.set(rel, cheerio.load(readFileSync(abs, "utf8")));
    return docs.get(rel);
  };
  const ids = (abs) => {
    if (!idsOf.has(abs)) {
      const $ = load(abs);
      const set = new Set();
      $("[id]").each((_, el) => set.add($(el).attr("id")));
      $("a[name]").each((_, el) => set.add($(el).attr("name")));
      idsOf.set(abs, set);
    }
    return idsOf.get(abs);
  };
  const resolve = (pathname) => {
    let hit = resolveGithubPages(root, pathname);
    if (hit.redirect) hit = { ...resolveGithubPages(root, hit.redirect), redirected: true };
    return hit;
  };

  const counts = { pages: pages.length, links: 0, anchors: 0, images: 0, sitemap: 0 };
  for (const rel of pages) {
    const route = routeOf(rel);
    const $ = load(path.join(root, rel));
    const is404 = rel === "404.html";

    // --- head
    const one = (sel, label, required) => {
      const n = $(sel).length;
      if (n > 1) add("head", route, `${n}× ${label}`);
      if (required && n === 0) add("head", route, `missing ${label}`);
    };
    one("head > title", "<title>", true);
    one('meta[name="description"]', "description", true);
    one('link[rel="canonical"]', "canonical", !is404);
    one('meta[name="robots"]', "robots", true);
    one('meta[name="viewport"]', "viewport", true);
    one("meta[charset]", "charset", true);
    for (const p of [
      "og:title",
      "og:url",
      "og:image",
      "og:type",
      "og:site_name",
      "og:locale",
      "og:description",
    ]) {
      one(`meta[property="${p}"]`, p, false);
    }
    for (const p of [
      "twitter:card",
      "twitter:title",
      "twitter:description",
      "twitter:image",
      "twitter:site",
    ]) {
      one(`meta[name="${p}"]`, p, false);
    }
    one('link[rel="alternate"][hreflang="en"]', "hreflang en", false);
    one('link[rel="alternate"][hreflang="x-default"]', "hreflang x-default", false);
    const canonical = $('link[rel="canonical"]').attr("href");
    if (canonical && !canonical.startsWith(`${ORIGIN}/`) && canonical !== ORIGIN) {
      add("head", route, `canonical not absolute on ${ORIGIN}: ${canonical}`);
    }
    const ogUrl = $('meta[property="og:url"]').attr("content");
    if (ogUrl && canonical && ogUrl !== canonical)
      add("head", route, `og:url ${ogUrl} ≠ canonical ${canonical}`);
    $('script[type="application/ld+json"]').each((_, el) => {
      try {
        JSON.parse($(el).text());
      } catch {
        add("head", route, "invalid JSON-LD");
      }
    });

    // --- images declared for social cards
    const ogImage = $('meta[property="og:image"]').attr("content");
    if (ogImage) {
      counts.images++;
      if (!ogImage.startsWith(`${ORIGIN}/`))
        add("image", route, `og:image not absolute: ${ogImage}`);
      else {
        const hit = resolve(new URL(ogImage).pathname);
        if (hit.status !== 200) add("image", route, `og:image not served: ${ogImage}`);
        else {
          const size = imageSize(readFileSync(hit.file));
          const w = $('meta[property="og:image:width"]').attr("content");
          const h = $('meta[property="og:image:height"]').attr("content");
          const t = $('meta[property="og:image:type"]').attr("content");
          if (!size) add("image", route, `og:image unreadable: ${ogImage}`);
          else {
            if (w && size.width && String(size.width) !== w)
              add("image", route, `og:image width ${w} ≠ ${size.width}`);
            if (h && size.height && String(size.height) !== h)
              add("image", route, `og:image height ${h} ≠ ${size.height}`);
            if (t && t !== size.type) add("image", route, `og:image type ${t} ≠ ${size.type}`);
          }
        }
      }
    }
    const twImage = $('meta[name="twitter:image"]').attr("content");
    if (twImage && twImage !== ogImage) add("image", route, `twitter:image ≠ og:image`);

    // --- links and anchors
    const refs = [];
    $("a[href]").each((_, el) => refs.push(["a", $(el).attr("href")]));
    $("link[href]").each((_, el) => {
      const rel2 = $(el).attr("rel") || "";
      if (/preconnect|dns-prefetch/.test(rel2)) return;
      refs.push(["link", $(el).attr("href")]);
    });
    $("script[src]").each((_, el) => refs.push(["script", $(el).attr("src")]));
    $("img[src]").each((_, el) => refs.push(["img", $(el).attr("src")]));
    $("source[srcset], img[srcset]").each((_, el) =>
      $(el)
        .attr("srcset")
        .split(",")
        .forEach((s) => refs.push(["srcset", s.trim().split(/\s+/)[0]]))
    );
    for (const [tag, raw] of refs) {
      if (!raw || /^(mailto:|tel:|javascript:|data:)/.test(raw)) continue;
      let url;
      try {
        url = new URL(raw, `${ORIGIN}${route === "/" ? "/" : route}`);
      } catch {
        add("link", route, `bad URL ${raw}`);
        continue;
      }
      if (url.origin !== ORIGIN) continue;
      counts.links++;
      const samePage = raw.startsWith("#");
      const hit = samePage ? { file: path.join(root, rel), status: 200 } : resolve(url.pathname);
      if (hit.status !== 200) {
        add("link", route, `${tag} → ${url.pathname} is ${hit.status}`);
        continue;
      }
      const frag = decodeURIComponent(url.hash.slice(1));
      if (frag && tag === "a" && hit.file.endsWith(".html")) {
        counts.anchors++;
        if (!ids(hit.file).has(frag))
          add("anchor", route, `${url.pathname}#${frag} has no such id`);
      }
    }
  }

  // --- sitemap
  const sitemapPath = path.join(root, "sitemap.xml");
  if (!existsSync(sitemapPath)) add("sitemap", "/sitemap.xml", "missing");
  else {
    const $s = cheerio.load(readFileSync(sitemapPath, "utf8"), { xml: true });
    $s("url > loc").each((_, el) => {
      const loc = $s(el).text().trim();
      counts.sitemap++;
      const u = new URL(loc);
      if (u.origin !== ORIGIN) return add("sitemap", loc, "not on the site origin");
      const hit = resolveGithubPages(root, u.pathname);
      if (hit.redirect) return add("sitemap", loc, `redirects to ${hit.redirect}`);
      if (hit.status !== 200) return add("sitemap", loc, `status ${hit.status}`);
      const $p = load(hit.file);
      const c = $p('link[rel="canonical"]').attr("href");
      if (c !== loc) add("sitemap", loc, `canonical is ${c}`);
      if (/noindex/.test($p('meta[name="robots"]').attr("content") || ""))
        add("sitemap", loc, "page is noindex");
    });
  }

  // --- robots
  const robots = existsSync(path.join(root, "robots.txt"))
    ? readFileSync(path.join(root, "robots.txt"), "utf8")
    : "";
  if (!/^Sitemap:\s*https:\/\/queryflux\.dev\/sitemap\.xml\s*$/m.test(robots))
    add("robots", "/robots.txt", "no Sitemap line for https://queryflux.dev/sitemap.xml");
  if (/^Disallow:\s*\/\s*$/m.test(robots)) add("robots", "/robots.txt", "disallows the whole site");

  // --- feeds and llms links
  for (const f of ["blog/rss.xml", "blog/atom.xml"]) {
    const p = path.join(root, f);
    if (!existsSync(p)) {
      add("feed", f, "missing");
      continue;
    }
    const xml = readFileSync(p, "utf8");
    for (const m of xml.matchAll(/<link>([^<]+)<\/link>|<link href="([^"]+)"/g)) {
      const u = new URL(m[1] || m[2]);
      if (u.origin !== ORIGIN) continue;
      const hit = resolve(u.pathname);
      if (hit.status !== 200) add("feed", f, `${u.pathname} is ${hit.status}`);
    }
  }
  for (const f of ["llms.txt", "llms-full.txt"]) {
    const p = path.join(root, f);
    if (!existsSync(p)) continue;
    for (const m of readFileSync(p, "utf8").matchAll(/https:\/\/queryflux\.dev(\/[^\s)>\]]*)?/g)) {
      const hit = resolve(m[1] || "/");
      if (hit.status !== 200) add("llms", f, `${m[0]} is ${hit.status}`);
    }
  }
  return { problems, pages, counts };
}

const standalone = args.includes("--no-baseline");
if (!standalone && !existsSync(baseDir)) {
  console.error(`✗ no baseline at ${baseDir}: run npm run parity:baseline, or pass --no-baseline`);
  process.exit(1);
}
const cand = check(candDir);
const base = standalone ? { problems: new Set(), pages: [] } : check(baseDir);
let failed = 0;
const newProblems = [...cand.problems].filter((p) => !base.problems.has(p)).sort();
const preExisting = [...cand.problems].filter((p) => base.problems.has(p)).sort();
const fixed = [...base.problems].filter((p) => !cand.problems.has(p)).sort();

// --- files that must not change
for (const f of standalone
  ? []
  : [
      "sitemap.xml",
      "robots.txt",
      "llms.txt",
      "llms-full.txt",
      "blog/rss.xml",
      "blog/atom.xml",
      "CNAME",
      ".nojekyll",
    ]) {
  const a = path.join(baseDir, f);
  const b = path.join(candDir, f);
  if (!existsSync(a) && !existsSync(b)) continue;
  if (!existsSync(a) || !existsSync(b) || !readFileSync(a).equals(readFileSync(b))) {
    newProblems.push(`file | /${f} | differs from the baseline`);
  }
}

// --- URL variants resolve as before
const variantsChecked = { n: 0 };
const describe = (root, hit) =>
  hit.redirect
    ? `301 → ${hit.redirect}`
    : `${hit.status} ${path.relative(root, hit.file).split(path.sep).join("/")}`;
for (const rel of base.pages) {
  const route = routeOf(rel);
  const stem = route === "/" ? "" : route;
  for (const v of new Set([route, `${stem}/`, `${stem || "/index"}.html`, `${stem}/index.html`])) {
    variantsChecked.n++;
    const a = describe(baseDir, resolveGithubPages(baseDir, v));
    const b = describe(candDir, resolveGithubPages(candDir, v));
    if (a !== b) newProblems.push(`url | ${v} | was ${a}, now ${b}`);
  }
}
if (!standalone && cand.pages.join() !== base.pages.join())
  newProblems.push("pages | | the set of HTML pages changed");

const c = cand.counts;
console.log(
  `Checked ${c.pages} pages: ${c.links} internal links, ${c.anchors} anchors, ${c.images} social images, ${c.sitemap} sitemap URLs, ${variantsChecked.n} URL variants.`
);
if (preExisting.length) {
  console.log(`\nPre-existing (also in the baseline, ${preExisting.length}):`);
  for (const p of preExisting) console.log(`  · ${p}`);
}
if (fixed.length) {
  console.log(`\nFixed since the baseline (${fixed.length}):`);
  for (const p of fixed) console.log(`  ✓ ${p}`);
}
if (newProblems.length) {
  failed = newProblems.length;
  console.log(`\n✗ ${failed} new problem(s):`);
  for (const p of newProblems) console.log(`  ✗ ${p}`);
} else console.log("\n✓ no new problems");
process.exit(failed ? 1 : 0);

#!/usr/bin/env node
// Checks that everything the exported site links to exists: pages, #anchors, images, scripts and
// stylesheets on every page, and the links in the feeds, llms.txt and the Markdown versions of pages. Links must lead to the
// page itself and not to a redirect, and redirects must lead to a page. External links are not
// requested. Every page must also have a Content-Security-Policy that allows its inline scripts.
//
// Usage: node scripts/site-check.mjs [--dir out]
import { createHash } from "node:crypto";
import { existsSync, readFileSync, readdirSync } from "node:fs";
import path from "node:path";
import {
  ORIGIN,
  exportDir,
  finish,
  inlineScripts,
  readPages,
  readRedirects,
} from "./lib/export.mjs";
import { createResolver } from "./serve.mjs";

const dir = exportDir();
const resolve = createResolver(dir);
const pages = readPages(dir);
const redirects = readRedirects(dir);
const redirectFiles = new Set(redirects.map(({ file }) => path.join(dir, file)));
const problems = [];
const counts = { links: 0, anchors: 0 };

/** Every id (and named anchor) of each page, by file. */
const anchors = new Map(
  pages.map(({ file, document }) => [
    path.join(dir, file),
    new Set(
      document
        .querySelectorAll("[id], a[name]")
        .flatMap((el) => [el.getAttribute("id"), el.getAttribute("name")])
    ),
  ])
);

/** The answer for a site URL, after a redirect if there is one. */
function follow(pathname) {
  const answer = resolve(pathname);
  return answer.redirect ? resolve(answer.redirect) : answer;
}

function checkUrl(where, raw, base = ORIGIN) {
  const url = URL.canParse(raw, base) ? new URL(raw, base) : null;
  if (!url) return problems.push(`${where}: invalid URL ${raw}`);
  if (url.origin !== ORIGIN) return;
  counts.links++;
  const { status, file } = follow(url.pathname);
  if (status !== 200) return problems.push(`${where}: ${url.pathname} does not exist`);
  if (redirectFiles.has(file)) return problems.push(`${where}: ${url.pathname} is a redirect`);
  const id = decodeURIComponent(url.hash.slice(1));
  if (!id || !anchors.has(file)) return;
  counts.anchors++;
  if (!anchors.get(file).has(id)) problems.push(`${where}: no #${id} on ${url.pathname}`);
}

for (const { route, document } of pages) {
  const urls = new Set();
  const all = (selector) => document.querySelectorAll(selector);
  for (const el of all("a[href], link[href]:not([rel=preconnect], [rel=dns-prefetch])")) {
    urls.add(el.getAttribute("href"));
  }
  for (const el of all("script[src], img[src], source[src], video[src], iframe[src]")) {
    urls.add(el.getAttribute("src"));
  }
  for (const el of all("img[srcset], source[srcset]")) {
    for (const candidate of el.getAttribute("srcset").split(",")) {
      urls.add(candidate.trim().split(/\s+/)[0]);
    }
  }
  for (const url of urls) checkUrl(route, url, ORIGIN + route);
}

for (const { route, to, document } of redirects) {
  checkUrl(route, to);
  const href = (selector) => document.querySelector(selector)?.getAttribute("href");
  if (href("link[rel=canonical]") !== ORIGIN + to || href("a") !== to) {
    problems.push(`${route}: the canonical, the link and the redirect to ${to} differ`);
  }
}

for (const { route, document } of [...pages, ...redirects]) {
  const csp =
    document.querySelector("meta[http-equiv=Content-Security-Policy]")?.getAttribute("content") ??
    "";
  if (!csp) problems.push(`${route}: no Content-Security-Policy`);
  for (const code of inlineScripts(document)) {
    const hash = createHash("sha256").update(code).digest("base64");
    if (!csp.includes(`'sha256-${hash}'`)) problems.push(`${route}: the policy blocks a script`);
  }
}

const markdown = readdirSync(dir, { recursive: true, encoding: "utf8" })
  .map((file) => file.split(path.sep).join("/"))
  .filter((file) => file.endsWith(".md"));

for (const file of ["blog/rss.xml", "blog/atom.xml", "llms.txt", ...markdown]) {
  if (!existsSync(path.join(dir, file))) {
    problems.push(`/${file} is missing`);
    continue;
  }
  const text = readFileSync(path.join(dir, file), "utf8");
  const urls = new Set(text.match(/https:\/\/queryflux\.dev\b[^\s<>")\]`]*/g));
  for (const url of urls) checkUrl(`/${file}`, url.replace(/[.,:]+$/, ""));
}

finish(
  problems,
  `Checked ${pages.length} pages and ${redirects.length} redirects: ` +
    `${counts.links} internal links, ${counts.anchors} anchors.`
);

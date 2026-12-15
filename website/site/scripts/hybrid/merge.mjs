#!/usr/bin/env node
// Overlays the routes the Next.js site owns (lib/hybrid-routes.json) onto the
// Docusaurus build in ../build, producing the single site GitHub Pages serves.
//
// For each owned route it copies the page HTML and the React Server Component
// payloads Next uses for client-side navigation. The hashed bundles in _next/
// never collide with Docusaurus's assets/. Nothing else is touched: robots.txt,
// sitemap.xml, llms.txt and every other page keep coming from Docusaurus until
// their section moves.
//
// Usage: node scripts/hybrid/merge.mjs [--out ../build] [--next out] [--dry-run]
import {
  cpSync,
  existsSync,
  readdirSync,
  readFileSync,
  statSync,
  mkdirSync,
  copyFileSync,
} from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const here = path.dirname(fileURLToPath(import.meta.url));
const siteDir = path.resolve(here, "../..");
const args = process.argv.slice(2);
const opt = (n, d) => (args.includes(n) ? args[args.indexOf(n) + 1] : d);
const target = path.resolve(siteDir, opt("--out", "../build"));
const nextOut = path.resolve(siteDir, opt("--next", "out"));
const dryRun = args.includes("--dry-run");
const { routes } = JSON.parse(readFileSync(path.join(siteDir, "lib/hybrid-routes.json"), "utf8"));

for (const dir of [target, nextOut]) {
  if (!existsSync(dir)) {
    console.error(`✗ missing build folder: ${dir}`);
    process.exit(1);
  }
}

function walkHtml(dir, base = dir, out = []) {
  for (const name of readdirSync(dir)) {
    const abs = path.join(dir, name);
    if (statSync(abs).isDirectory()) {
      if (dir === base && name === "_next") continue;
      walkHtml(abs, base, out);
    } else if (name.endsWith(".html")) out.push(path.relative(base, abs).split(path.sep).join("/"));
  }
  return out;
}
const routeOf = (rel) => (rel === "index.html" ? "/" : `/${rel.replace(/\.html$/, "")}`);
const owns = (route) =>
  routes.some((r) => (r.endsWith("*") ? route.startsWith(r.slice(0, -1)) : route === r));

// Every route Next exported that the ownership list claims.
const nextPages = walkHtml(nextOut)
  .filter((f) => !f.startsWith("_not-found"))
  .map((f) => ({ file: f, route: routeOf(f) }));
const owned = nextPages.filter((p) => owns(p.route));
const missing = routes.filter((r) => !r.endsWith("*") && !nextPages.some((p) => p.route === r));
if (missing.length) {
  console.error(`✗ owned routes not exported by Next: ${missing.join(", ")}`);
  process.exit(1);
}

const copies = [];
for (const { file, route } of owned) {
  const stem = file.replace(/\.html$/, ""); // "index", "community", "docs/intro"
  copies.push(file);
  if (existsSync(path.join(nextOut, `${stem}.txt`))) copies.push(`${stem}.txt`);
  // Segment payloads: <stem>/__next.*.txt, or __next.*.txt at the root for "/".
  const segDir = route === "/" ? nextOut : path.join(nextOut, stem);
  if (existsSync(segDir) && statSync(segDir).isDirectory()) {
    for (const name of readdirSync(segDir)) {
      if (name.startsWith("__next.") && statSync(path.join(segDir, name)).isFile()) {
        copies.push(path.relative(nextOut, path.join(segDir, name)).split(path.sep).join("/"));
      }
    }
  }
}

console.log(
  `${dryRun ? "[dry run] " : ""}Next owns ${owned.length} route(s): ${owned.map((p) => p.route).join(", ") || "none"}`
);
if (!dryRun) {
  if (owned.length)
    cpSync(path.join(nextOut, "_next"), path.join(target, "_next"), { recursive: true });
  for (const rel of copies) {
    mkdirSync(path.dirname(path.join(target, rel)), { recursive: true });
    copyFileSync(path.join(nextOut, rel), path.join(target, rel));
  }
}
console.log(
  `✓ ${copies.length} file(s) ${dryRun ? "would be" : ""} copied into ${path.relative(process.cwd(), target) || target}`
);

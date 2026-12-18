#!/usr/bin/env node
// Compares two site inventories (see inventory.mjs) and fails on any
// difference that is not explicitly allowed.
//
// Usage:
//   node scripts/parity/compare.mjs <baseline.json> <candidate.json>
//        [--routes /,/community,/404]   only compare these routes (prefix "x*" matches a prefix)
//        [--allow allow.json]           expected differences, each with a reason
//        [--report out.json]            write every difference to a file
//
// allow.json: [{ "match": "<regex on 'route|field|detail'>", "reason": "why this differs" }]
import { readFileSync, writeFileSync } from "node:fs";

const args = process.argv.slice(2);
const opt = (name) => {
  const i = args.indexOf(name);
  return i === -1 ? undefined : args[i + 1];
};
const [basePath, candPath] = args.filter(
  (a, i) => !a.startsWith("--") && !(i > 0 && args[i - 1].startsWith("--"))
);
if (!basePath || !candPath) {
  console.error(
    "Usage: compare.mjs <baseline.json> <candidate.json> [--routes a,b*] [--allow allow.json] [--report out.json]"
  );
  process.exit(2);
}
const base = JSON.parse(readFileSync(basePath, "utf8"));
const cand = JSON.parse(readFileSync(candPath, "utf8"));
const allow = opt("--allow") ? JSON.parse(readFileSync(opt("--allow"), "utf8")) : [];
const allowRes = allow.map((a) => ({ ...a, re: new RegExp(a.match), used: 0 }));
const scope = opt("--routes")
  ?.split(",")
  .map((s) => s.trim())
  .filter(Boolean);

const inScope = (route) =>
  !scope || scope.some((s) => (s.endsWith("*") ? route.startsWith(s.slice(0, -1)) : route === s));

// Framework fingerprints that carry no meaning for readers or search engines.
const IGNORED_META = /^(name:generator|name:docusaurus_|name:docsearch:|name:next-size-adjust)/;
const COMPARED_LINK_RELS = new Set([
  "canonical",
  "icon",
  "alternate",
  "describedby",
  "preconnect",
  "apple-touch-icon",
  "manifest",
]);

const diffs = [];
const allowed = [];
function report(route, field, detail, baseVal, candVal) {
  const key = `${route}|${field}|${detail}`;
  const hit = allowRes.find((a) => a.re.test(key));
  const entry = { route, field, detail, baseline: baseVal, candidate: candVal };
  if (hit) {
    hit.used += 1;
    allowed.push({ ...entry, reason: hit.reason });
  } else {
    diffs.push(entry);
  }
}

const stable = (v) => JSON.stringify(v, Object.keys(flattenKeys(v)).sort());
function flattenKeys(v, acc = {}) {
  if (v && typeof v === "object") {
    for (const k of Object.keys(v)) {
      acc[k] = true;
      flattenKeys(v[k], acc);
    }
  }
  return acc;
}

function compareList(route, field, a, b, keyFn = (x) => (typeof x === "string" ? x : stable(x))) {
  const A = new Map(a.map((x) => [keyFn(x), x]));
  const B = new Map(b.map((x) => [keyFn(x), x]));
  for (const [k, v] of A) if (!B.has(k)) report(route, field, `missing ${k}`, v, undefined);
  for (const [k, v] of B) if (!A.has(k)) report(route, field, `extra ${k}`, undefined, v);
}

// Fragments any page links to, per target route: these ids must survive.
function linkedFragments(inv) {
  const out = new Map();
  for (const page of Object.values(inv.pages)) {
    for (const href of page.hrefs) {
      const m = href.match(/^(?:https:\/\/queryflux\.dev)?(\/[^#?]*)?(?:\?[^#]*)?#(.+)$/);
      if (!m) continue;
      const target = m[1] ? m[1].replace(/\.html$/, "") : page.route;
      let frag;
      try {
        frag = decodeURIComponent(m[2]);
      } catch {
        frag = m[2];
      }
      if (!out.has(target)) out.set(target, new Set());
      out.get(target).add(frag);
    }
  }
  return out;
}

// 1. Routes
const baseRoutes = Object.keys(base.pages).filter(inScope);
const candRoutes = Object.keys(cand.pages).filter(inScope);
for (const r of baseRoutes) if (!cand.pages[r]) report(r, "route", "missing route", r, undefined);
for (const r of candRoutes) if (!base.pages[r]) report(r, "route", "extra route", undefined, r);

const baseFrags = linkedFragments(base);

// 2. Per-page fields
for (const r of baseRoutes) {
  const A = base.pages[r];
  const B = cand.pages[r];
  if (!B) continue;
  if (stable(A.title) !== stable(B.title)) report(r, "title", "differs", A.title, B.title);
  if (A.lang !== B.lang) report(r, "lang", "differs", A.lang, B.lang);
  const metaA = A.meta.filter(([k]) => !IGNORED_META.test(k));
  const metaB = B.meta.filter(([k]) => !IGNORED_META.test(k));
  compareList(r, "meta", metaA, metaB, ([k, v]) => `${k}=${v}`);
  const linkKey = (l) => `${l.rel} ${l.href} ${l.type} ${l.hreflang} ${l.title} ${l.sizes}`.trim();
  compareList(
    r,
    "link",
    A.links.filter((l) => COMPARED_LINK_RELS.has(l.rel)),
    B.links.filter((l) => COMPARED_LINK_RELS.has(l.rel)),
    linkKey
  );
  compareList(r, "jsonld", A.jsonld, B.jsonld);
  const hA = A.headings.map((h) => `h${h.level}#${h.id} ${h.text}`);
  const hB = B.headings.map((h) => `h${h.level}#${h.id} ${h.text}`);
  if (stable(hA) !== stable(hB)) {
    compareList(r, "heading", hA, hB);
    if (!diffs.concat(allowed).some((d) => d.route === r && d.field === "heading"))
      report(r, "heading", "order differs", hA, hB);
  }
  const idsB = new Set(B.ids);
  for (const frag of baseFrags.get(r) || []) {
    if (A.ids.includes(frag) && !idsB.has(frag))
      report(r, "anchor", `linked fragment #${frag} missing`, frag, undefined);
  }
  compareList(r, "href", A.hrefs, B.hrefs);
  compareList(r, "image", A.images, B.images);
  if (A.content.text !== B.content.text) {
    let i = 0;
    while (i < A.content.text.length && A.content.text[i] === B.content.text[i]) i += 1;
    report(
      r,
      "content",
      `text differs at char ${i}`,
      A.content.text.slice(Math.max(0, i - 60), i + 120),
      B.content.text.slice(Math.max(0, i - 60), i + 120)
    );
  }
}

// 3. Site files (only when comparing the whole site, or when explicitly scoped)
const siteScope = !scope || scope.includes("@site");
if (siteScope) {
  const sm = (inv) =>
    (inv.sitemap || []).map((u) => `${u.loc} ${u.lastmod} ${u.changefreq} ${u.priority}`);
  compareList("@site", "sitemap", sm(base), sm(cand));
  for (const f of new Set([...Object.keys(base.siteFiles), ...Object.keys(cand.siteFiles)])) {
    if (f === "sitemap.xml") continue;
    const a = base.siteFiles[f];
    const b = cand.siteFiles[f];
    if (a === b) continue;
    if (a === undefined) report("@site", "file", `extra ${f}`, undefined, b.slice(0, 200));
    else if (b === undefined) report("@site", "file", `missing ${f}`, a.slice(0, 200), undefined);
    else {
      const la = a.split("\n");
      const lb = b.split("\n");
      compareList("@site", `file:${f}`, la, lb, (x) => x);
      if (stable(la) !== stable(lb) && !diffs.concat(allowed).some((d) => d.field === `file:${f}`))
        report("@site", `file:${f}`, "line order differs", null, null);
    }
  }
  compareList("@site", "files", base.files, cand.files);
}

// 4. Report
const byField = {};
for (const d of diffs) byField[d.field] = (byField[d.field] || 0) + 1;
if (opt("--report")) writeFileSync(opt("--report"), JSON.stringify({ diffs, allowed }, null, 1));
const unusedAllows = allowRes.filter((a) => a.used === 0).map((a) => a.match);

console.log(`Compared ${baseRoutes.length} baseline routes (${candRoutes.length} candidate).`);
console.log(
  `Allowed differences: ${allowed.length}${unusedAllows.length ? ` (unused allow rules: ${unusedAllows.join(" ; ")})` : ""}`
);
if (diffs.length === 0) {
  console.log("✓ No unexpected differences.");
} else {
  console.log(`✗ ${diffs.length} unexpected differences: ${JSON.stringify(byField)}`);
  for (const d of diffs.slice(0, Number(opt("--show") || 40))) {
    console.log(`  ${d.route} [${d.field}] ${d.detail}`);
    if (d.field === "content" || d.field === "title")
      console.log(
        `     base: ${JSON.stringify(d.baseline)}\n     cand: ${JSON.stringify(d.candidate)}`
      );
  }
  process.exitCode = 1;
}

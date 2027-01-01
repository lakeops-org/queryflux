#!/usr/bin/env node
// Runs last in "npm run build", on out/. Adds a Content-Security-Policy to every HTML page, so the
// browser runs only the site's own scripts and the site talks only to the hosts listed here.
// GitHub Pages cannot send headers, so the policy is a <meta> tag, and the inline scripts of a page
// are allowed one by one, by hash. Fails the build when a page loads something the policy blocks.
//
// A <meta> policy cannot hold frame-ancestors, which needs a real header.
//
// Usage: node scripts/content-security-policy.mjs [--dir out]
import { createHash } from "node:crypto";
import { readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { exportDir, finish, inlineScripts, readPages, readRedirects } from "./lib/export.mjs";

/** Hosts of the analytics services that are on in this build (see components/layout/analytics.tsx). */
const analytics = { script: [], connect: [], img: [] };
if (process.env.NEXT_PUBLIC_OPENPANEL_CLIENT_ID?.trim()) {
  analytics.connect.push("https://api.openpanel.dev");
}
if (process.env.NEXT_PUBLIC_GA_MEASUREMENT_ID?.trim()) {
  const collectors = [
    "https://*.google-analytics.com",
    "https://*.analytics.google.com",
    "https://www.googletagmanager.com",
  ];
  analytics.script.push("https://www.googletagmanager.com");
  analytics.connect.push(...collectors);
  analytics.img.push(...collectors);
}

/** Author pictures: github.com/<name>.png redirects to the avatars host. */
const IMAGE_HOSTS = ["https://github.com", "https://avatars.githubusercontent.com"];

const policy = (hashes) =>
  Object.entries({
    "default-src": ["'self'"],
    // 'wasm-unsafe-eval' lets the search run its WebAssembly. It does not allow eval().
    "script-src": ["'self'", "'wasm-unsafe-eval'", ...analytics.script, ...hashes],
    // React and the search box set style attributes.
    "style-src": ["'self'", "'unsafe-inline'"],
    "img-src": ["'self'", "data:", ...IMAGE_HOSTS, ...analytics.img],
    "connect-src": ["'self'", ...analytics.connect],
    "frame-src": ["'none'"],
    "object-src": ["'none'"],
    "base-uri": ["'none'"],
    "form-action": ["'self'"],
  })
    .map(([name, values]) => `${name} ${values.join(" ")}`)
    .join("; ");

const dir = exportDir();
const problems = [];
const pages = [...readPages(dir), ...readRedirects(dir)];
for (const { file, route, document } of pages) {
  const images = document
    .querySelectorAll("img[src], source[srcset]")
    .flatMap((el) => [el.getAttribute("src"), el.getAttribute("srcset")])
    .filter((url) => /^(https?:)?\/\//i.test(url ?? ""));
  for (const url of images) {
    if (!IMAGE_HOSTS.some((host) => url.startsWith(`${host}/`))) {
      problems.push(`${route}: put ${url} in public/img, or add its host to IMAGE_HOSTS`);
    }
  }
  for (const el of document.querySelectorAll(
    "iframe, object, embed, base, script[src^='http'], script[src^='//']"
  )) {
    problems.push(`${route}: <${el.rawTagName}> to another site is blocked by the policy`);
  }

  const hashes = inlineScripts(document).map(
    (code) => `'sha256-${createHash("sha256").update(code).digest("base64")}'`
  );
  const tag = `<meta http-equiv="Content-Security-Policy" content="${policy([...new Set(hashes)])}">`;
  const html = readFileSync(path.join(dir, file), "utf8");
  // Right after the charset: a policy only covers what comes after it.
  const withPolicy = html.replace(/<meta charset="utf-8"\s*\/?>/i, (charset) => charset + tag);
  if (withPolicy === html) problems.push(`${route}: no <meta charset> to put the policy after`);
  else if (!document.querySelector("meta[http-equiv=Content-Security-Policy]")) {
    writeFileSync(path.join(dir, file), withPolicy);
  }
}
finish(problems, `Content-Security-Policy on ${pages.length} pages`);

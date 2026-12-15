#!/usr/bin/env node
// Builds the deployable site the way CI does and runs every check against the
// Docusaurus baseline (npm run parity:baseline). Stops at the first failure.
//
//   1. Docusaurus build (website/build)       skip with --skip-docusaurus
//   2. Next.js build, CSS bundle               npm run build
//   3. merge the Next routes into the build    npm run hybrid:merge
//   4. search index                            npm run search:index
//   5. SEO checks on the merged build          (website) npm run seo:check
//      links, anchors, head tags, social images, npm run site:check
//      sitemap, robots, feeds, URL variants
//   6. inventory of every page vs baseline     parity:inventory + parity:compare
//   7. pixels and layout of the Next routes,   parity:visual (+ states.json)
//      all widths and browsers
//   8. functional smoke test                   scripts/e2e/smoke.mjs
//
// Usage: node scripts/validate.mjs [--skip-docusaurus] [--browsers chromium,webkit,firefox]
import { spawnSync } from "node:child_process";
import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const siteDir = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const websiteDir = path.resolve(siteDir, "..");
const args = process.argv.slice(2);
const browsers = args.includes("--browsers") ? args[args.indexOf("--browsers") + 1] : null;

for (const f of [".parity/baseline.json", ".parity/baseline-build"]) {
  if (!existsSync(path.join(siteDir, f))) {
    console.error(`✗ missing ${f}: run npm run parity:baseline first`);
    process.exit(1);
  }
}

const { routes } = JSON.parse(readFileSync(path.join(siteDir, "lib/hybrid-routes.json"), "utf8"));
const exactRoutes = routes.filter((r) => !r.endsWith("*"));
const browserArgs = browsers ? ["--browsers", browsers] : [];

const steps = [
  !args.includes("--skip-docusaurus") && ["Docusaurus build", "npm", ["run", "build"], websiteDir],
  ["Next.js build", "npm", ["run", "build"], siteDir],
  ["Merge Next routes", "npm", ["run", "hybrid:merge"], siteDir],
  ["Search index", "npm", ["run", "search:index"], siteDir],
  ["SEO checks", "npm", ["run", "seo:check"], websiteDir],
  ["Links, head tags, sitemap, URLs", "npm", ["run", "site:check"], siteDir],
  [
    "Inventory",
    "node",
    ["scripts/parity/inventory.mjs", "../build", ".parity/candidate.json"],
    siteDir,
  ],
  [
    "Inventory vs baseline",
    "node",
    [
      "scripts/parity/compare.mjs",
      ".parity/baseline.json",
      ".parity/candidate.json",
      "--allow",
      "scripts/parity/allow.json",
      "--report",
      ".parity/compare-report.json",
    ],
    siteDir,
  ],
  [
    "Visual parity",
    "node",
    [
      "scripts/parity/visual.mjs",
      "--base",
      ".parity/baseline-build",
      "--cand",
      "../build",
      "--routes",
      exactRoutes.join(","),
      "--states",
      "scripts/parity/states.json",
      "--out",
      ".parity/visual",
      ...browserArgs,
    ],
    siteDir,
  ],
  ["Smoke test", "node", ["scripts/e2e/smoke.mjs", ...browserArgs], siteDir],
].filter(Boolean);

const started = Date.now();
for (const [name, cmd, cmdArgs, cwd] of steps) {
  console.log(`\n▶ ${name}`);
  const t = Date.now();
  const res = spawnSync(cmd, cmdArgs, { cwd, stdio: "inherit" });
  if (res.status !== 0) {
    console.error(`\n✗ ${name} failed (exit ${res.status})`);
    process.exit(1);
  }
  console.log(`✓ ${name} (${((Date.now() - t) / 1000).toFixed(0)}s)`);
}
console.log(
  `\n✓ all ${steps.length} validation steps passed in ${((Date.now() - started) / 60000).toFixed(1)} min`
);

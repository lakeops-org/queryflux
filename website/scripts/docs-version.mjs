#!/usr/bin/env node
// Freezes the unreleased docs as a new release: copies docs/ to versioned_docs/version-X and
// sidebars.json to versioned_sidebars/version-X-sidebars.json, and puts X first in versions.json,
// which makes it the version at /docs. The copies keep the dates of their sources, in
// content-dates.json (see lib/content/git-dates.ts); run it with the full git history.
//
// Usage: npm run docs:version -- 0.5.0
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { cpSync, existsSync, mkdirSync, readFileSync, readdirSync, writeFileSync } from "node:fs";
import path from "node:path";
import { SITE_DIR } from "./lib/export.mjs";

function fail(message) {
  console.error(`✗ ${message}`);
  process.exit(1);
}

const version = process.argv[2];
if (!/^\d+\.\d+\.\d+$/.test(version ?? "")) fail("usage: npm run docs:version -- <x.y.z>");

const inSite = (...parts) => path.join(SITE_DIR, ...parts);
const versionsFile = inSite("versions.json");
const docsDir = inSite("versioned_docs", `version-${version}`);
const sidebarFile = inSite("versioned_sidebars", `version-${version}-sidebars.json`);
const versions = JSON.parse(readFileSync(versionsFile, "utf8"));
if (versions.includes(version) || existsSync(docsDir)) fail(`version ${version} already exists`);

cpSync(inSite("docs"), docsDir, { recursive: true });
mkdirSync(path.dirname(sidebarFile), { recursive: true });
cpSync(inSite("sidebars.json"), sidebarFile);

const datesFile = inSite("content-dates.json");
const dates = JSON.parse(readFileSync(datesFile, "utf8"));
for (const file of readdirSync(docsDir, { recursive: true, encoding: "utf8" }).sort()) {
  if (!/\.mdx?$/.test(file)) continue;
  const name = file.split(path.sep).join("/");
  const content = readFileSync(path.join(docsDir, file));
  const blob = createHash("sha1").update(`blob ${content.length}\0`).update(content).digest("hex");
  const pinned = dates[`docs/${name}`];
  const date =
    pinned?.blob === blob
      ? pinned.date
      : execFileSync("git", ["log", "-1", "--format=%cI", "--", `docs/${name}`], {
          cwd: SITE_DIR,
          encoding: "utf8",
        }).trim();
  if (date) dates[`versioned_docs/version-${version}/${name}`] = { date, blob };
}
writeFileSync(datesFile, `${JSON.stringify(dates, null, 2)}\n`);
writeFileSync(versionsFile, `${JSON.stringify([version, ...versions], null, 2)}\n`);
console.log(`✓ docs ${version} frozen; it is now the latest release, served at /docs`);

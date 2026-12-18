#!/usr/bin/env node
// Builds the reference site that every parity check compares against: the
// Docusaurus site at a git ref (default origin/main), built in a separate
// worktree so the branch being checked is never touched.
//
// Output: .parity/baseline-build (the static site) and .parity/baseline.json
// (its inventory, see inventory.mjs).
//
// Usage: node scripts/parity/baseline.mjs [--ref origin/main]
import { execFileSync } from "node:child_process";
import { cpSync, existsSync, rmSync, mkdirSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { buildInventory } from "./inventory.mjs";
import { writeFileSync } from "node:fs";

const here = path.dirname(fileURLToPath(import.meta.url));
const siteDir = path.resolve(here, "../..");
const parityDir = path.join(siteDir, ".parity");
const args = process.argv.slice(2);
const ref = args.includes("--ref") ? args[args.indexOf("--ref") + 1] : "origin/main";
const worktree = path.join(parityDir, "baseline-src");
const run = (cmd, argv, cwd) => execFileSync(cmd, argv, { cwd, stdio: "inherit" });

mkdirSync(parityDir, { recursive: true });
if (existsSync(worktree)) run("git", ["worktree", "remove", "--force", worktree], siteDir);
run("git", ["worktree", "add", "--detach", worktree, ref], siteDir);
const website = path.join(worktree, "website");
run("npm", ["ci", "--no-audit", "--no-fund"], website);
run("npm", ["run", "build"], website);

const out = path.join(parityDir, "baseline-build");
rmSync(out, { recursive: true, force: true });
cpSync(path.join(website, "build"), out, { recursive: true });
const inv = buildInventory(out);
writeFileSync(path.join(parityDir, "baseline.json"), JSON.stringify(inv, null, 1));
console.log(
  `✓ baseline from ${ref}: ${Object.keys(inv.pages).length} pages, ${inv.sitemap?.length ?? 0} sitemap URLs`
);
run("git", ["worktree", "remove", "--force", worktree], siteDir);

#!/usr/bin/env node
// Copies ../static (the site's images, CNAME, .nojekyll, robots.txt, llms.txt)
// into public/, which Next.js serves and exports as-is. The files keep their
// paths, so /img/... URLs are unchanged.
//
// During the move off Docusaurus, ../static stays the single source: both
// builds read it. macOS Finder duplicates ("file 2.png") are skipped.
import { cpSync, existsSync, rmSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const here = path.dirname(fileURLToPath(import.meta.url));
const src = path.resolve(here, "../../static");
const dest = path.resolve(here, "../public");

if (!existsSync(src)) {
  console.error(`✗ static folder not found: ${src}`);
  process.exit(1);
}
rmSync(dest, { recursive: true, force: true });
cpSync(src, dest, {
  recursive: true,
  filter: (p) => !/ \d+(\.[^/]*)?$/.test(path.basename(p)),
});
console.log(`✓ static assets copied to public/`);

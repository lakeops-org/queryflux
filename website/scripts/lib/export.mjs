// Shared by the scripts that read the exported site in out/.
import { existsSync, readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import * as cheerio from "cheerio";

export const SITE_DIR = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");
export const ORIGIN = "https://queryflux.dev";

/** The value of a "--name value" command line option. */
export function option(name, fallback) {
  const i = process.argv.indexOf(`--${name}`);
  return i === -1 ? fallback : process.argv[i + 1];
}

/** The exported site: out/, or the folder given with --dir. */
export function exportDir() {
  const dir = path.resolve(SITE_DIR, option("dir", "out"));
  if (!existsSync(path.join(dir, "index.html"))) {
    console.error(`✗ no exported site in ${dir}: run "npm run build" first`);
    process.exit(1);
  }
  return dir;
}

/** Every HTML file of the export with its URL path ("/", "/docs/intro") and parsed document. */
function readHtml(dir) {
  return readdirSync(dir, { recursive: true, encoding: "utf8" })
    .map((file) => file.split(path.sep).join("/"))
    .filter((file) => file.endsWith(".html") && !/^(_next|pagefind)\//.test(file))
    .sort()
    .map((file) => ({
      file,
      route: `/${file.replace(/(^|\/)index\.html$/, "").replace(/\.html$/, "")}`,
      $: cheerio.load(readFileSync(path.join(dir, file), "utf8")),
    }));
}

const refreshOf = ({ $ }) => $("meta[http-equiv=refresh]").attr("content");

/** The pages with content, without the redirects. */
export const readPages = (dir) => readHtml(dir).filter((page) => !refreshOf(page));

/** The pages that only send visitors on (see finish-export.mjs), with the path they lead to. */
export const readRedirects = (dir) =>
  readHtml(dir)
    .filter(refreshOf)
    .map((page) => ({ ...page, to: refreshOf(page).replace(/^0; url=/, "") }));

/** The code of the inline scripts of a page. Data blocks such as JSON-LD do not run. */
export const inlineScripts = ($) =>
  $("script:not([src])")
    .toArray()
    .filter((el) => !el.attribs.type || /^(module|text\/javascript)$/.test(el.attribs.type))
    .map((el) => $(el).text());

/** Prints the problems found and ends the process: status 1 if there are any. */
export function finish(problems, summary) {
  for (const problem of problems) console.error(`✗ ${problem}`);
  if (problems.length) console.error(`\n${problems.length} problem(s). ${summary}`);
  else console.log(`✓ ${summary}`);
  process.exit(problems.length ? 1 : 0);
}

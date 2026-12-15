#!/usr/bin/env node
// Static file server that resolves URLs the way GitHub Pages does, so parity
// checks see exactly what queryflux.dev serves:
//   1. the exact file           /llms.txt        -> llms.txt
//   2. the path plus ".html"    /docs/intro      -> docs/intro.html
//   3. a directory index        /docs/next/      -> docs/next/index.html
//                               /docs/next       -> 301 to /docs/next/ (only when index.html exists)
//   4. otherwise 404.html with status 404
//
// Usage: node scripts/parity/serve.mjs <dir> [port]
import { createServer } from "node:http";
import { createReadStream, statSync } from "node:fs";
import path from "node:path";

const TYPES = {
  ".html": "text/html; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".mjs": "text/javascript; charset=utf-8",
  ".json": "application/json; charset=utf-8",
  ".xml": "application/xml; charset=utf-8",
  ".txt": "text/plain; charset=utf-8",
  ".svg": "image/svg+xml",
  ".png": "image/png",
  ".jpg": "image/jpeg",
  ".jpeg": "image/jpeg",
  ".webp": "image/webp",
  ".avif": "image/avif",
  ".gif": "image/gif",
  ".ico": "image/x-icon",
  ".woff": "font/woff",
  ".woff2": "font/woff2",
  ".ttf": "font/ttf",
  ".wasm": "application/wasm",
  ".pf_meta": "application/octet-stream",
  ".pf_index": "application/octet-stream",
  ".pf_fragment": "application/octet-stream",
  ".pagefind": "application/octet-stream",
};

function isFile(p) {
  try {
    return statSync(p).isFile();
  } catch {
    return false;
  }
}

/** Resolve a URL pathname against root. Returns {file, status} or {redirect}. */
export function resolveGithubPages(root, pathname) {
  let rel;
  try {
    rel = decodeURIComponent(pathname);
  } catch {
    return { file: path.join(root, "404.html"), status: 404 };
  }
  const abs = path.join(root, rel);
  if (!abs.startsWith(path.resolve(root)))
    return { file: path.join(root, "404.html"), status: 404 };
  if (!rel.endsWith("/") && isFile(abs)) return { file: abs, status: 200 };
  if (!rel.endsWith("/") && isFile(`${abs}.html`)) return { file: `${abs}.html`, status: 200 };
  if (isFile(path.join(abs, "index.html"))) {
    if (!rel.endsWith("/")) return { redirect: `${pathname}/` };
    return { file: path.join(abs, "index.html"), status: 200 };
  }
  return { file: path.join(root, "404.html"), status: 404 };
}

export function startServer(root, port = 0) {
  const resolvedRoot = path.resolve(root);
  const server = createServer((req, res) => {
    const url = new URL(req.url, "http://localhost");
    const hit = resolveGithubPages(resolvedRoot, url.pathname);
    if (hit.redirect) {
      res.writeHead(301, { Location: hit.redirect + url.search });
      res.end();
      return;
    }
    if (!isFile(hit.file)) {
      res.writeHead(hit.status, { "Content-Type": "text/plain" });
      res.end("Not found");
      return;
    }
    const type = TYPES[path.extname(hit.file).toLowerCase()] || "application/octet-stream";
    res.writeHead(hit.status, { "Content-Type": type });
    createReadStream(hit.file).pipe(res);
  });
  return new Promise((resolve) => {
    server.listen(port, "127.0.0.1", () => resolve(server));
  });
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const [dir, port = "4000"] = process.argv.slice(2);
  if (!dir) {
    console.error("Usage: serve.mjs <dir> [port]");
    process.exit(2);
  }
  const server = await startServer(dir, Number(port));
  console.log(`Serving ${path.resolve(dir)} at http://127.0.0.1:${server.address().port}`);
}

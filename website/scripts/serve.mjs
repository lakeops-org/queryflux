#!/usr/bin/env node
// Serves the exported site the way GitHub Pages does:
//   1. the exact file         /llms.txt    -> llms.txt
//   2. the path plus ".html"  /docs/intro  -> docs/intro.html
//   3. a folder's index.html, with a redirect to the URL ending in "/"
//   4. otherwise 404.html with status 404
//
// Usage: node scripts/serve.mjs [--dir out] [--port 3000]
import { createReadStream, readdirSync } from "node:fs";
import { createServer } from "node:http";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { exportDir, option } from "./lib/export.mjs";

const TYPES = {
  ".html": "text/html; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".json": "application/json; charset=utf-8",
  ".xml": "application/xml; charset=utf-8",
  ".txt": "text/plain; charset=utf-8",
  ".md": "text/markdown; charset=utf-8",
  ".svg": "image/svg+xml",
  ".png": "image/png",
  ".jpg": "image/jpeg",
  ".jpeg": "image/jpeg",
  ".webp": "image/webp",
  ".gif": "image/gif",
  ".ico": "image/x-icon",
  ".woff": "font/woff",
  ".woff2": "font/woff2",
};

/**
 * Returns a function that tells what GitHub Pages answers for a URL path: { status, file } or
 * { status, redirect }. It works on the list of files because names are case-sensitive there,
 * unlike on macOS and Windows disks.
 */
export function createResolver(dir) {
  const files = new Set(
    readdirSync(dir, { recursive: true, withFileTypes: true })
      .filter((entry) => entry.isFile())
      .map((entry) => path.relative(dir, path.join(entry.parentPath, entry.name)))
      .map((file) => file.split(path.sep).join("/"))
  );
  const answer = (status, file) => ({ status, file: path.join(dir, file) });
  return (pathname) => {
    let name;
    try {
      name = decodeURIComponent(pathname).slice(1);
    } catch {
      return answer(404, "404.html");
    }
    if (name === "" || name.endsWith("/")) name += "index.html";
    if (files.has(name)) return answer(200, name);
    if (files.has(`${name}.html`)) return answer(200, `${name}.html`);
    if (files.has(`${name}/index.html`)) return { status: 301, redirect: `${pathname}/` };
    return answer(404, "404.html");
  };
}

/** Starts the server; port 0 picks a free one. */
export function startServer(dir, port = 0) {
  const resolve = createResolver(dir);
  const server = createServer((req, res) => {
    // Not new URL(req.url, base): "//x" would parse as a host.
    const [pathname, query] = req.url.split(/\?(.*)/s);
    const { status, file, redirect } = resolve(pathname);
    if (redirect) {
      res.writeHead(status, { Location: redirect + (query ? `?${query}` : "") }).end();
      return;
    }
    const type = TYPES[path.extname(file).toLowerCase()] ?? "application/octet-stream";
    res.writeHead(status, { "Content-Type": type });
    if (req.method === "HEAD") res.end();
    else createReadStream(file).pipe(res);
  });
  return new Promise((started, reject) => {
    server.once("error", reject);
    server.listen(port, "127.0.0.1", () => started(server));
  });
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const server = await startServer(exportDir(), Number(option("port", 3000)));
  console.log(`Serving the exported site at http://localhost:${server.address().port}`);
}

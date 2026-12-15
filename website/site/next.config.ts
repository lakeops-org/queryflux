import path from "node:path";
import type { NextConfig } from "next";

const nextConfig: NextConfig = {
  // queryflux.dev is served by GitHub Pages: the whole site is exported as
  // static files at build time.
  output: "export",
  // Pages are written as `docs/intro.html`, served at `/docs/intro`, exactly as
  // the Docusaurus build did, so every URL and canonical stays the same.
  trailingSlash: false,
  // GitHub Pages cannot optimise images on request.
  images: { unoptimized: true },
  reactStrictMode: true,
  poweredByHeader: false,
  turbopack: {
    root: path.resolve(__dirname),
  },
};

export default nextConfig;

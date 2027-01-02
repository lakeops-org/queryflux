import path from "node:path";
import type { NextConfig } from "next";

const nextConfig: NextConfig = {
  // queryflux.dev is served by GitHub Pages: the whole site is exported as
  // static files at build time.
  output: "export",
  // Pages are written as `docs/intro.html`, which GitHub Pages serves at `/docs/intro`.
  trailingSlash: false,
  // GitHub Pages cannot optimise images on request.
  images: { unoptimized: true },
  reactStrictMode: true,
  poweredByHeader: false,
  // Keep `next dev` from writing an AGENTS.md here.
  agentRules: false,
  turbopack: {
    root: path.resolve(__dirname),
  },
};

export default nextConfig;

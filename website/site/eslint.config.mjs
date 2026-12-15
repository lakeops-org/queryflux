import { createRequire } from "node:module";
import unusedImports from "eslint-plugin-unused-imports";

const require = createRequire(import.meta.url);
const nextConfig = require("eslint-config-next/core-web-vitals");

const config = [
  // macOS Finder duplicates ("file 2.tsx") are stale local copies, never source.
  {
    ignores: [
      "**/* 2.*",
      "**/* 3.*",
      "**/* 2/**",
      "**/* 3/**",
      ".next/**",
      "out/**",
      "public/**",
      ".parity/**",
      "next-env.d.ts",
    ],
  },
  ...nextConfig,
  {
    files: ["**/*.{js,jsx,ts,tsx,mjs,mts,cts}"],
    plugins: {
      "unused-imports": unusedImports,
    },
    rules: {
      "no-unused-vars": "off",
      "@typescript-eslint/no-unused-vars": "off",
      "unused-imports/no-unused-imports": "error",
      // The site is a static export with unoptimized images, so next/image
      // would only change the markup the pages are compared against.
      "@next/next/no-img-element": "off",
    },
  },
];

export default config;

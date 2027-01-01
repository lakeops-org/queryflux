import { createRequire } from "node:module";
import unusedImports from "eslint-plugin-unused-imports";

const require = createRequire(import.meta.url);
const nextConfig = require("eslint-config-next/core-web-vitals");

const config = [
  { ignores: [".next/**", "out/**", "public/**", "next-env.d.ts"] },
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
      // GitHub Pages cannot resize images, so next/image would bring nothing here.
      "@next/next/no-img-element": "off",
    },
  },
];

export default config;

import type { Config } from "tailwindcss";

const config: Config = {
  content: ["./app/**/*.{ts,tsx,mdx}", "./components/**/*.{ts,tsx,mdx}", "./lib/**/*.{ts,tsx}"],
  // The site's base styles come from styles/globals.css; Tailwind's reset would
  // change them, so only components and utilities are generated.
  // Infima's .container (max-width from --ifm-container-width) is the site's
  // layout container; Tailwind's own .container would override it.
  corePlugins: {
    preflight: false,
    container: false,
  },
  theme: {
    extend: {},
  },
  plugins: [],
};

export default config;

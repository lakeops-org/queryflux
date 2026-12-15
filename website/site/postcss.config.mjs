/**
 * postcss-preset-env with default options is what Docusaurus ran over the same
 * stylesheets (it includes autoprefixer), so the CSS browsers get, e.g. the
 * expanded system-ui font fallbacks, matches the old site.
 *
 * @type {import('postcss-load-config').Config}
 */
const config = {
  plugins: {
    tailwindcss: {},
    "postcss-preset-env": {},
  },
};

export default config;

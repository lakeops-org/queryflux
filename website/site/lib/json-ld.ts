import { FAVICON_PATH, GITHUB_REPO_URL, LAKEOPS_URL, SITE_URL, TWITTER_URL } from "./site";

/** Structured data on every page, as the Docusaurus site's headTags declared it. */
export const SITE_JSON_LD = [
  {
    "@context": "https://schema.org",
    "@type": "SoftwareSourceCode",
    name: "QueryFlux",
    description:
      "Open-source SQL query proxy and router in Rust. Front protocols include Trino HTTP, PostgreSQL wire, MySQL wire, Snowflake HTTP, Arrow Flight, and MCP; backends include Trino, DuckDB, StarRocks, and more with routing, guardrails, and sqlglot dialect translation.",
    url: SITE_URL,
    codeRepository: GITHUB_REPO_URL,
    license: "https://www.apache.org/licenses/LICENSE-2.0",
    programmingLanguage: "Rust",
  },
  {
    "@context": "https://schema.org",
    "@type": "WebSite",
    name: "QueryFlux",
    url: SITE_URL,
    description:
      "Docs, blog, and community for QueryFlux — one SQL endpoint for tools and AI agents across many engines.",
    publisher: {
      "@type": "Organization",
      name: "LakeOps",
      url: LAKEOPS_URL,
      sameAs: [GITHUB_REPO_URL, TWITTER_URL],
    },
  },
  {
    "@context": "https://schema.org",
    "@type": "Organization",
    name: "QueryFlux",
    url: SITE_URL,
    logo: `${SITE_URL}${FAVICON_PATH}`,
    sameAs: [GITHUB_REPO_URL, TWITTER_URL],
  },
];

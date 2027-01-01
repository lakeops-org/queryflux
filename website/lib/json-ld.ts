import type { SidebarItem } from "@/components/docs/sidebar-items";
import type { Doc } from "./content/docs";
import { getLatestVersion } from "./docs-versions";
import { socialImage } from "./og/cards";
import {
  FAVICON_PATH,
  GITHUB_ORG_URL,
  GITHUB_REPO_URL,
  LAKEOPS_LINKEDIN_URL,
  LAKEOPS_URL,
  SITE_NAME,
  SITE_URL,
  TWITTER_URL,
  absoluteUrl,
} from "./site";

/** Ids of the nodes in SITE_JSON_LD, for other structured data to point to. */
const PROJECT_ID = `${SITE_URL}/#organization`;
export const PUBLISHER_ID = `${LAKEOPS_URL}/#organization`;
export const WEBSITE_ID = `${SITE_URL}/#website`;
const SOFTWARE_ID = `${SITE_URL}/#software`;

const LICENSE_URL = "https://www.apache.org/licenses/LICENSE-2.0";

/** Structured data on every page: the site, the software and who is behind them. */
export const SITE_JSON_LD = {
  "@context": "https://schema.org",
  "@graph": [
    {
      "@type": "WebSite",
      "@id": WEBSITE_ID,
      name: SITE_NAME,
      url: `${SITE_URL}/`,
      description:
        "Docs, blog, and community for QueryFlux, one SQL endpoint for tools and AI agents across many engines.",
      inLanguage: "en",
      about: { "@id": SOFTWARE_ID },
      publisher: { "@id": PUBLISHER_ID },
    },
    {
      "@type": "SoftwareApplication",
      "@id": SOFTWARE_ID,
      name: SITE_NAME,
      url: `${SITE_URL}/`,
      description:
        "QueryFlux is an open-source SQL proxy and query router written in Rust. Clients and AI agents connect over Trino HTTP, PostgreSQL, MySQL, Snowflake, Arrow Flight SQL or MCP, and QueryFlux routes each query to Trino, DuckDB, StarRocks, ClickHouse, Athena, Snowflake or another engine, translating the SQL dialect and applying guardrails on the way.",
      applicationCategory: "DeveloperApplication",
      operatingSystem: "Linux",
      softwareVersion: getLatestVersion().name,
      license: LICENSE_URL,
      isAccessibleForFree: true,
      sameAs: GITHUB_REPO_URL,
      downloadUrl: `${GITHUB_REPO_URL}/releases`,
      offers: { "@type": "Offer", price: 0, priceCurrency: "USD" },
      author: { "@id": PROJECT_ID },
      publisher: { "@id": PUBLISHER_ID },
    },
    {
      "@type": "SoftwareSourceCode",
      "@id": `${SITE_URL}/#source`,
      name: `${SITE_NAME} source code`,
      url: GITHUB_REPO_URL,
      codeRepository: GITHUB_REPO_URL,
      programmingLanguage: "Rust",
      license: LICENSE_URL,
      targetProduct: { "@id": SOFTWARE_ID },
    },
    {
      "@type": "Organization",
      "@id": PROJECT_ID,
      name: SITE_NAME,
      url: `${SITE_URL}/`,
      logo: absoluteUrl(FAVICON_PATH),
      sameAs: [GITHUB_REPO_URL],
      parentOrganization: { "@id": PUBLISHER_ID },
    },
    {
      "@type": "Organization",
      "@id": PUBLISHER_ID,
      name: "LakeOps",
      url: LAKEOPS_URL,
      sameAs: [GITHUB_ORG_URL, LAKEOPS_LINKEDIN_URL, TWITTER_URL],
    },
  ],
};

type Breadcrumb = { name: string; path: string };

/** A page's place in the site: the home page, then `levels` down to the page itself. */
export function breadcrumbListJsonLd(levels: Breadcrumb[]) {
  return {
    "@context": "https://schema.org",
    "@type": "BreadcrumbList",
    itemListElement: [{ name: SITE_NAME, path: "/" }, ...levels].map(({ name, path }, i) => ({
      "@type": "ListItem",
      position: i + 1,
      name,
      item: absoluteUrl(path),
    })),
  };
}

/** The page of a sidebar level: its own, or the "Overview" a category starts with. */
function levelPath(item: SidebarItem): string | undefined {
  if (item.type === "link" || item.href) return item.href;
  const [first] = item.items;
  return first?.type === "link" && first.label === "Overview" ? first.href : undefined;
}

/** Breadcrumbs of a docs page from its sidebar levels. Levels without a page are left out. */
export function docBreadcrumbsJsonLd(trail: SidebarItem[], docsHome: string) {
  const levels: Breadcrumb[] = [{ name: "Docs", path: docsHome }];
  for (const item of trail) {
    const path = levelPath(item);
    // An overview page goes by the name of its category.
    if (path && path !== levels.at(-1)?.path) levels.push({ name: item.label, path });
  }
  return breadcrumbListJsonLd(levels);
}

/** schema.org TechArticle, for a docs page. */
export function docJsonLd(doc: Doc) {
  const url = absoluteUrl(doc.path);
  return {
    "@context": "https://schema.org",
    "@type": "TechArticle",
    "@id": `${url}#article`,
    mainEntityOfPage: url,
    url,
    headline: doc.title,
    description: doc.description,
    image: absoluteUrl(socialImage(doc.path).path),
    inLanguage: "en",
    ...(doc.lastUpdated ? { dateModified: doc.lastUpdated.toISOString() } : {}),
    isPartOf: { "@id": WEBSITE_ID },
    about: { "@id": SOFTWARE_ID },
    author: { "@id": PROJECT_ID },
    publisher: { "@id": PUBLISHER_ID },
  };
}

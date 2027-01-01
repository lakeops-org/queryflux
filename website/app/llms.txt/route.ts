import { getPosts } from "@/lib/content/blog";
import { listedDocs } from "@/lib/page-markdown";
import { GITHUB_REPO_URL, absoluteUrl } from "@/lib/site";

export const dynamic = "force-static";

const INTRO = `# QueryFlux

> QueryFlux is an open-source SQL proxy and query router written in Rust. It gives tools and AI agents one endpoint across Trino, DuckDB, StarRocks, ClickHouse, Athena, Snowflake and more, with routing, dialect translation, guardrails, access control and a record of every query.

QueryFlux sits in front of engines you already run. Clients keep their drivers (Trino HTTP, PostgreSQL wire, MySQL wire, Snowflake HTTP, Arrow Flight SQL, MCP). QueryFlux chooses the engine by the routing rules you write, translates the dialect with sqlglot when client and engine differ, applies the guardrails, row filters and column masks you configure, and records the query. It does not store tables or run a query across two engines. The canonical site is ${absoluteUrl("/")} — use that host, not www.

Use QueryFlux when clients or AI agents need more than one query engine or Trino cluster, when ETL and dashboards compete for the same engine, when small queries should leave an expensive warehouse, or when an agent needs SQL access with guardrails and a record of each query. It isn't needed for one engine on one cluster, and PgBouncer or ProxySQL fit better for pooling connections to an application database.

- [Home](${absoluteUrl("/")}): product overview
- [Blog](${absoluteUrl("/blog")}): essays and how-to posts
- [Community](${absoluteUrl("/community")}): Slack and GitHub Discussions
- [Source](${GITHUB_REPO_URL}): Apache-2.0 repository

The docs linked below describe the latest release. Every docs page and blog post is also available as Markdown: add .md to its URL, for example ${absoluteUrl("/docs/configuration.md")}. All of them in one file: ${absoluteUrl("/llms-full.txt")}

AI coding assistants can install a skill that writes and checks QueryFlux configs: npx skills add ${absoluteUrl("")}`;

/** Listed in this order; the other sections are sorted by title. */
const START_HERE = [
  "intro",
  "when-to-use",
  "getting-started",
  "configuration",
  "studio",
  "authentication",
  "trino-gateway-alternative",
];

/** Sections in reading order, each with the docs folder it lists. Other docs go to "Reference". */
const SECTIONS: [heading: string, folder: string][] = [
  ["Quickstarts", "quickstart/"],
  ["Install", "installation/"],
  ["Agents", "agentic/"],
  ["Access control", "access-control/"],
  ["Architecture", "architecture/"],
  ["Frontends", "architecture/frontends/"],
  ["Extending QueryFlux", "architecture/adding-support/"],
  ["Operations", "operations/"],
];

function sectionOf(id: string): string {
  if (START_HERE.includes(id)) return "Start here";
  // Of nested folders, the deeper one wins.
  const matches = SECTIONS.filter(([, folder]) => id.startsWith(folder));
  return matches.sort((a, b) => b[1].length - a[1].length)[0]?.[0] ?? "Reference";
}

type Page = { title: string; path: string; description?: string };

function section(heading: string, pages: Page[]): string {
  const links = pages.map(({ title, path, description }) => {
    const link = `- [${title}](${absoluteUrl(path)})`;
    return description ? `${link}: ${description.replace(/\s+/g, " ")}` : link;
  });
  return [`## ${heading}`, "", ...links].join("\n");
}

/** The site for language models (https://llmstxt.org): latest docs and blog posts, with summaries. */
export function GET() {
  const docs = listedDocs();
  const docSections = ["Start here", ...SECTIONS.map(([heading]) => heading), "Reference"]
    .map((heading) => ({
      heading,
      pages: docs
        .filter((doc) => sectionOf(doc.id) === heading)
        .sort(
          (a, b) =>
            START_HERE.indexOf(a.id) - START_HERE.indexOf(b.id) || a.title.localeCompare(b.title)
        ),
    }))
    .filter(({ pages }) => pages.length > 0)
    .map(({ heading, pages }) => section(heading, pages));

  return new Response([INTRO, ...docSections, section("Blog", getPosts())].join("\n\n") + "\n");
}

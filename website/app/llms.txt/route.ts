import { getPosts } from "@/lib/content/blog";
import { getDocs } from "@/lib/content/docs";
import { getLatestVersion } from "@/lib/docs-versions";
import { GITHUB_REPO_URL, absoluteUrl } from "@/lib/site";

export const dynamic = "force-static";

const INTRO = `# QueryFlux

> QueryFlux is an open-source SQL proxy and query router written in Rust. It gives tools and AI agents one endpoint across Trino, DuckDB, StarRocks, ClickHouse, Athena, Snowflake and more, with routing, dialect translation, guardrails, access control and a record of every query.

QueryFlux sits in front of engines you already run. Clients keep their drivers (Trino HTTP, PostgreSQL wire, MySQL wire, Snowflake HTTP, Arrow Flight SQL, MCP). QueryFlux chooses the engine by the routing rules you write, translates the dialect with sqlglot when client and engine differ, applies the guardrails, row filters and column masks you configure, and records the query. It does not store tables or run a query across two engines. The canonical site is ${absoluteUrl("/")} — use that host, not www.

- [Home](${absoluteUrl("/")}): product overview
- [Blog](${absoluteUrl("/blog")}): essays and how-to posts
- [Community](${absoluteUrl("/community")}): Slack and GitHub Discussions
- [Source](${GITHUB_REPO_URL}): Apache-2.0 repository

The docs linked below describe the latest release.`;

/** Listed in this order; the other sections are sorted by title. */
const START_HERE = ["intro", "getting-started", "configuration", "studio", "authentication"];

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
  const docs = [...getDocs(getLatestVersion()).values()].filter((doc) => !doc.unlisted);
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

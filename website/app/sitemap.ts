import type { MetadataRoute } from "next";
import { dateModified, getPosts } from "@/lib/content/blog";
import { getDocs } from "@/lib/content/docs";
import { lastUpdatedIn } from "@/lib/content/git-dates";
import { getLatestVersion } from "@/lib/docs-versions";
import { absoluteUrl } from "@/lib/site";

export const dynamic = "force-static";

/** Pages that rank above the rest of the docs. */
const KEY_DOCS: Record<string, number> = {
  "/docs/intro": 0.9,
  "/docs/getting-started": 0.9,
  "/docs/when-to-use": 0.9,
  "/docs/trino-gateway-alternative": 0.8,
  "/docs/configuration": 0.8,
  "/docs/access-control/overview": 0.8,
  "/docs/agentic/overview": 0.8,
  "/docs/architecture/guardrails": 0.8,
  "/docs/architecture/overview": 0.8,
  "/docs/architecture/routing-and-clusters": 0.8,
};

function docPriority(path: string): number {
  return KEY_DOCS[path] ?? (path.startsWith("/docs/quickstart/") ? 0.8 : 0.7);
}

/**
 * Pages open to search engines: the home, community and blog pages, every post, and the
 * docs of the latest release. The dates are the last commits of the source files, so they
 * change only when a page does.
 */
export default function sitemap(): MetadataRoute.Sitemap {
  const docs = [...getDocs(getLatestVersion()).values()].filter((doc) => !doc.unlisted);
  const posts = getPosts().toSorted((a, b) => (a.path < b.path ? -1 : 1));

  const entry = (path: string, priority: number, date?: Date) => ({
    url: absoluteUrl(path),
    lastModified: date?.toISOString().slice(0, 10),
    changeFrequency: "weekly" as const,
    priority,
  });

  return [
    entry("/blog", 0.8, posts.map(dateModified).toSorted((a, b) => +b - +a)[0]),
    ...posts.map((post) => entry(post.path, 0.8, dateModified(post))),
    entry("/community", 0.6, lastUpdatedIn("components/community")),
    ...docs.map((doc) => entry(doc.path, docPriority(doc.path), doc.lastUpdated)),
    entry("/", 1, lastUpdatedIn("components/home")),
  ];
}

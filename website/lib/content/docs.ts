import { listMarkdown, readJson, readList, readSource } from "./files";
import { lastUpdated } from "./git-dates";
import { getDocsVersions, type DocsVersion } from "@/lib/docs-versions";

/** The first paragraph as plain text: the description of a doc that doesn't set one. */
function firstParagraph(body: string): string | undefined {
  return body
    .split(/\n{2,}/)
    .map((block) => block.trim())
    .find((block) => /^[\p{L}\d*_`[]/u.test(block))
    ?.replace(/!?\[([^\]]*)\]\([^)]*\)/g, "$1")
    .replace(/[*_`]/g, "")
    .replace(/\s+/g, " ");
}

export type Doc = {
  /** Path without extension, the same in every version: "architecture/overview". */
  id: string;
  version: DocsVersion;
  /** Page URL path, e.g. "/docs/0.3.0/architecture/overview". */
  path: string;
  sourcePath: string;
  title: string;
  /** Label in the sidebar, pager and breadcrumbs. */
  sidebarLabel: string;
  description?: string;
  keywords?: string[];
  /** Reachable by URL, but left out of navigation, the sitemap and search engines. */
  unlisted: boolean;
  lastUpdated?: Date;
  /** Markdown source without front matter. */
  body: string;
};

const contentDir = (v: DocsVersion) =>
  v.name === "current" ? "docs" : `versioned_docs/version-${v.name}`;

const cache = new Map<string, Map<string, Doc>>();

/** All published docs of a version, by id. Drafts are left out. */
export function getDocs(version: DocsVersion): Map<string, Doc> {
  const cached = cache.get(version.name);
  if (cached) return cached;
  const dir = contentDir(version);
  const docs = new Map<string, Doc>();
  for (const file of listMarkdown(dir)) {
    const source = readSource(`${dir}/${file}`);
    const { data, body, sourcePath } = source;
    if (data.draft === true) continue;
    if (data.slug)
      throw new Error(`${sourcePath}: a doc's URL is its file path, "slug" does nothing`);
    const id = file.replace(/\.mdx?$/, "");
    const heading = body.match(/^#\s+(.+)$/m)?.[1];
    const title = (data.title as string | undefined) ?? heading ?? id;
    docs.set(id, {
      id,
      version,
      path: `${version.basePath}/${id}`,
      sourcePath,
      title,
      sidebarLabel: (data.sidebar_label as string | undefined) ?? title,
      description: (data.description as string | undefined) ?? firstParagraph(body),
      keywords: readList(source, "keywords"),
      unlisted: data.unlisted === true,
      lastUpdated: lastUpdated(sourcePath),
      body,
    });
  }
  cache.set(version.name, docs);
  return docs;
}

export function getAllDocs(): Doc[] {
  return getDocsVersions().flatMap((v) => [...getDocs(v).values()]);
}

export type SidebarEntry =
  | string
  | { type: "doc"; id: string; label?: string }
  | { type: "link"; label: string; href: string }
  | {
      type: "category";
      label: string;
      collapsed?: boolean;
      link?: { type: "doc"; id: string };
      items: SidebarEntry[];
    };

/** The sidebar as written: sidebars.json, or a release's file in versioned_sidebars/. */
export function getSidebarSource(version: DocsVersion): SidebarEntry[] {
  const file =
    version.name === "current"
      ? "sidebars.json"
      : `versioned_sidebars/version-${version.name}-sidebars.json`;
  return readJson<{ docsSidebar: SidebarEntry[] }>(file).docsSidebar;
}

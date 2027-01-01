import { getDocs, getSidebarSource, type Doc, type SidebarEntry } from "./docs";
import { trailTo, withBasePath, type SidebarItem } from "@/components/docs/sidebar-items";
import { getDocsVersions, type DocsVersion } from "@/lib/docs-versions";

function requireDoc(version: DocsVersion, id: string): Doc {
  const doc = getDocs(version).get(id);
  if (!doc) throw new Error(`The ${version.label} sidebar lists "${id}", which is not a doc`);
  return doc;
}

/** Adds labels; `href` holds doc ids. Unlisted docs and empty categories are left out. */
function resolveEntries(version: DocsVersion, entries: SidebarEntry[]): SidebarItem[] {
  return entries.flatMap((entry): SidebarItem[] => {
    if (typeof entry === "string") return resolveEntries(version, [{ type: "doc", id: entry }]);
    if (entry.type === "link") return [entry];
    if (entry.type === "doc") {
      const doc = requireDoc(version, entry.id);
      if (doc.unlisted) return [];
      return [{ type: "link", label: entry.label ?? doc.sidebarLabel, href: doc.id }];
    }
    const { label, collapsed = true } = entry;
    const page = entry.link && requireDoc(version, entry.link.id);
    const href = page?.unlisted ? undefined : page?.id;
    const items = resolveEntries(version, entry.items);
    if (items.length > 0) return [{ type: "category", label, collapsed, href, items }];
    return href ? [{ type: "link", label, href }] : [];
  });
}

const sidebars = new Map<string, SidebarItem[]>();

export function getSidebar(version: DocsVersion): SidebarItem[] {
  let sidebar = sidebars.get(version.name);
  if (!sidebar) {
    sidebar = withBasePath(resolveEntries(version, getSidebarSource(version)), version.basePath);
    sidebars.set(version.name, sidebar);
  }
  return sidebar;
}

/** Ids of the listed docs in reading order: a category's own page, then its items. */
function readingOrder(version: DocsVersion): string[] {
  const visit = (entry: SidebarEntry): string[] => {
    if (typeof entry === "string") return [entry];
    if (entry.type === "link") return [];
    if (entry.type === "doc") return [entry.id];
    return [...(entry.link ? [entry.link.id] : []), ...entry.items.flatMap(visit)];
  };
  return getSidebarSource(version)
    .flatMap(visit)
    .filter((id) => !requireDoc(version, id).unlisted);
}

/** The docs before and after a doc in its sidebar. */
export function getAdjacentDocs(doc: Doc): { previous?: Doc; next?: Doc } {
  const order = readingOrder(doc.version);
  const index = order.indexOf(doc.id);
  if (index === -1) return {};
  const docAt = (i: number) => (order[i] ? requireDoc(doc.version, order[i]) : undefined);
  return { previous: docAt(index - 1), next: docAt(index + 1) };
}

/**
 * What the browser needs to show the right sidebar and version links for any docs page. It is part
 * of every page, so it holds ids, which are the same in every version and compress well.
 */
export type DocsVersionNav = Pick<DocsVersion, "name" | "basePath"> & {
  /** `href` holds doc ids; see withBasePath. */
  sidebar: SidebarItem[];
  /** Docs that are not in the sidebar. */
  otherDocIds: string[];
};

export function getDocsNav(): DocsVersionNav[] {
  return getDocsVersions().map((version) => {
    const sidebar = resolveEntries(version, getSidebarSource(version));
    return {
      name: version.name,
      basePath: version.basePath,
      sidebar,
      otherDocIds: [...getDocs(version).keys()].filter((id) => trailTo(sidebar, id).length === 0),
    };
  });
}

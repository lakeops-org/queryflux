import { isInternalUrl } from "@/lib/routes";

export type SidebarLink = {
  type: "link";
  label: string;
  /** Page path, or the URL of another site. */
  href: string;
};

export type SidebarCategory = {
  type: "category";
  label: string;
  /** Whether it starts closed on pages outside it. */
  collapsed: boolean;
  /** The category's own page, when it has one. */
  href?: string;
  items: SidebarItem[];
};

export type SidebarItem = SidebarLink | SidebarCategory;

/** Turns doc ids in `href` into page paths; URLs of other sites stay as they are. */
export function withBasePath(items: SidebarItem[], basePath: string): SidebarItem[] {
  const toPath = (href: string) => (isInternalUrl(href) ? `${basePath}/${href}` : href);
  return items.map((item) =>
    item.type === "link"
      ? { ...item, href: toPath(item.href) }
      : {
          ...item,
          href: item.href && toPath(item.href),
          items: withBasePath(item.items, basePath),
        }
  );
}

/** Whether an item is the page at `path`, or a category that holds it at any depth. */
export function containsPath(item: SidebarItem, path: string): boolean {
  if (item.href === path) return true;
  return item.type === "category" && item.items.some((child) => containsPath(child, path));
}

/** Items from the top level down to the page at `path`; empty when the sidebar lacks it. */
export function trailTo(items: SidebarItem[], path: string): SidebarItem[] {
  const item = items.find((candidate) => containsPath(candidate, path));
  if (!item) return [];
  if (item.type === "link" || item.href === path) return [item];
  return [item, ...trailTo(item.items, path)];
}

/** The first page inside a category. */
export function firstPageIn(category: SidebarCategory): string | undefined {
  for (const item of category.items) {
    const href = item.href ?? (item.type === "category" ? firstPageIn(item) : undefined);
    if (href) return href;
  }
  return undefined;
}

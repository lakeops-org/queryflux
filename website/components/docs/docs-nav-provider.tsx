"use client";

import { usePathname } from "next/navigation";
import { createContext, useContext, useMemo, type ReactNode } from "react";
import Sidebar from "./sidebar";
import { containsPath, withBasePath, type SidebarItem } from "./sidebar-items";
import { DocsPageProvider, type ActiveDoc } from "@/components/navbar/docs-nav-context";
import type { DocsVersionNav } from "@/lib/content/docs-nav";
import { pagePath } from "@/lib/routes";

const inSidebar = (version: DocsVersionNav, id: string) =>
  version.sidebar.some((item) => containsPath(item, id));

const hasDoc = (version: DocsVersionNav, id: string) =>
  inSidebar(version, id) || version.otherDocIds.includes(id);

function findActiveDoc(versions: DocsVersionNav[], pathname: string): ActiveDoc | undefined {
  for (const version of versions) {
    if (!pathname.startsWith(`${version.basePath}/`)) continue;
    const id = pathname.slice(version.basePath.length + 1);
    if (!hasDoc(version, id)) continue;
    const alternates = versions
      .filter((other) => hasDoc(other, id))
      .map((other) => [other.name, `${other.basePath}/${id}`]);
    return {
      versionName: version.name,
      alternates: Object.fromEntries(alternates),
      inSidebar: inSidebar(version, id),
    };
  }
  return undefined;
}

type ActiveSidebar = { versionName: string; items: SidebarItem[]; activePath: string };

const ActiveSidebarContext = createContext<ActiveSidebar | undefined>(undefined);

/** The sidebar of the page being viewed; undefined for a doc no sidebar lists. */
export function useActiveSidebar(): ActiveSidebar | undefined {
  return useContext(ActiveSidebarContext);
}

/**
 * Works out from the URL which doc is open, for the docs layout and the navbar. The layout stays
 * mounted from one doc to the next, so it can't get the doc from the page.
 */
export default function DocsNavProvider({
  versions,
  children,
}: {
  versions: DocsVersionNav[];
  children: ReactNode;
}) {
  const activePath = pagePath(usePathname());
  const activeDoc = useMemo(() => findActiveDoc(versions, activePath), [versions, activePath]);

  const activeSidebar = useMemo(() => {
    const version = versions.find((v) => v.name === activeDoc?.versionName);
    if (!version || !activeDoc?.inSidebar) return undefined;
    const items = withBasePath(version.sidebar, version.basePath);
    return { versionName: version.name, items, activePath };
  }, [versions, activeDoc, activePath]);

  const page = useMemo(
    () => ({
      activeDoc,
      renderMobileMenu:
        activeSidebar &&
        ((onNavigate: () => void) => (
          <Sidebar
            key={activeSidebar.versionName}
            items={activeSidebar.items}
            activePath={activeSidebar.activePath}
            onNavigate={onNavigate}
          />
        )),
    }),
    [activeDoc, activeSidebar]
  );

  return (
    <ActiveSidebarContext.Provider value={activeSidebar}>
      <DocsPageProvider value={page}>{children}</DocsPageProvider>
    </ActiveSidebarContext.Provider>
  );
}

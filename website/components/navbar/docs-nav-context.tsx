"use client";

import { createContext, useContext, useSyncExternalStore, type ReactNode } from "react";
import type { DocsVersion } from "@/lib/docs-versions";

/** The doc being viewed, when the page is a doc. */
export type ActiveDoc = {
  versionName: string;
  /** For each version name, the same doc's path in that version (when it exists). */
  alternates: Record<string, string>;
  /** False for the few docs that can only be reached by a direct link. */
  inSidebar: boolean;
};

/** What a docs page adds to the navbar. */
type DocsPage = {
  activeDoc?: ActiveDoc;
  /** The docs sidebar for the mobile drawer; call `onNavigate` to close the drawer. */
  renderMobileMenu?: (onNavigate: () => void) => ReactNode;
};

type DocsNav = DocsPage & { versions: DocsVersion[] };

const DocsVersionsContext = createContext<DocsVersion[] | null>(null);
const DocsPageContext = createContext<DocsPage>({});

export function DocsVersionsProvider({
  versions,
  children,
}: {
  versions: DocsVersion[];
  children: ReactNode;
}) {
  return <DocsVersionsContext.Provider value={versions}>{children}</DocsVersionsContext.Provider>;
}

/** Wraps the page frame on docs pages, where the open doc changes without remounting the navbar. */
export function DocsPageProvider({ value, children }: { value: DocsPage; children: ReactNode }) {
  return <DocsPageContext.Provider value={value}>{children}</DocsPageContext.Provider>;
}

export function useDocsNav(): DocsNav {
  const versions = useContext(DocsVersionsContext);
  const page = useContext(DocsPageContext);
  if (!versions) throw new Error("useDocsNav must be used inside DocsVersionsProvider");
  return { versions, ...page };
}

// The reader's last chosen docs version, kept between visits.
const PREFERRED_VERSION_KEY = "docs-preferred-version-default";

// Fired on this page when the preferred version changes ("storage" only fires in other tabs).
const PREFERRED_VERSION_EVENT = "qf-preferred-version";

export function savePreferredVersion(name: string): void {
  try {
    window.localStorage.setItem(PREFERRED_VERSION_KEY, name);
  } catch {
    // Storage can be unavailable (private mode); the choice is then not kept.
  }
  window.dispatchEvent(new Event(PREFERRED_VERSION_EVENT));
}

function subscribePreferredVersion(onChange: () => void): () => void {
  window.addEventListener("storage", onChange);
  window.addEventListener(PREFERRED_VERSION_EVENT, onChange);
  return () => {
    window.removeEventListener("storage", onChange);
    window.removeEventListener(PREFERRED_VERSION_EVENT, onChange);
  };
}

function readPreferredVersion(): string | null {
  try {
    return window.localStorage.getItem(PREFERRED_VERSION_KEY);
  } catch {
    return null;
  }
}

/**
 * The docs version the navbar shows: the version being viewed, else the reader's preferred version, else the latest release.
 */
export function useDisplayedVersion(): DocsVersion {
  const { versions, activeDoc } = useDocsNav();
  // Unknown when prerendering; read from storage once the page has hydrated.
  const preferred = useSyncExternalStore(
    subscribePreferredVersion,
    readPreferredVersion,
    () => null
  );
  const latest = versions.find((v) => v.isLatest) ?? versions[0];
  const byName = (name: string | null | undefined) =>
    name ? versions.find((v) => v.name === name) : undefined;
  return byName(activeDoc?.versionName) ?? byName(preferred) ?? latest;
}

/** Where a version's dropdown entry leads: the same doc in that version, else its main doc. */
export function versionTargetPath(version: DocsVersion, activeDoc?: ActiveDoc): string {
  return activeDoc?.alternates[version.name] ?? version.mainDocPath;
}

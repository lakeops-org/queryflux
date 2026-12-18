"use client";

import { createContext, useContext, useSyncExternalStore, type ReactNode } from "react";
import type { DocsVersion } from "@/lib/docs-versions";

/** The doc being viewed, when the page is a doc. */
export type ActiveDoc = {
  versionName: string;
  /** For each version name, the same doc's path in that version (when it exists). */
  alternates: Record<string, string>;
};

type DocsNav = { versions: DocsVersion[]; activeDoc?: ActiveDoc };

const DocsNavContext = createContext<DocsNav | null>(null);

export function DocsNavProvider({ value, children }: { value: DocsNav; children: ReactNode }) {
  return <DocsNavContext.Provider value={value}>{children}</DocsNavContext.Provider>;
}

export function useDocsNav(): DocsNav {
  const ctx = useContext(DocsNavContext);
  if (!ctx) throw new Error("useDocsNav must be used inside DocsNavProvider");
  return ctx;
}

// Same storage key as the Docusaurus docs plugin, so the choice carries over
// between pages served by either site.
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
 * The docs version the navbar shows, as Docusaurus picks it: the version
 * being viewed, else the reader's preferred version, else the latest release.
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

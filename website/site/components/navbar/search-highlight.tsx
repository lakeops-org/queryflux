"use client";

import Mark from "mark.js";
import { usePathname } from "next/navigation";
import { useEffect } from "react";

// After picking a search result, highlight the searched words on the page it
// opens, as @cmfcmf/docusaurus-search-local's HighlightSearchResults did:
// mark.js over <article> for docs and blog posts, over <main> otherwise.

export const HIGHLIGHT_STORAGE_KEY = "qf-search-highlight";

type Pending = { path: string; terms: string[]; isDocsOrBlog: boolean };

export default function SearchHighlight() {
  const pathname = usePathname();
  useEffect(() => {
    let pending: Pending | null = null;
    try {
      const raw = window.sessionStorage.getItem(HIGHLIGHT_STORAGE_KEY);
      if (raw) {
        pending = JSON.parse(raw) as Pending;
        if (pending.path === pathname) window.sessionStorage.removeItem(HIGHLIGHT_STORAGE_KEY);
        else pending = null;
      }
    } catch {
      pending = null;
    }
    if (!pending || pending.terms.length === 0) return undefined;
    const root = pending.isDocsOrBlog
      ? document.getElementsByTagName("article")[0]
      : document.getElementsByTagName("main")[0];
    if (!root) return undefined;
    const mark = new Mark(root);
    const options = { ignoreJoiners: true };
    mark.mark(pending.terms, options);
    return () => mark.unmark(options);
  }, [pathname]);
  return null;
}

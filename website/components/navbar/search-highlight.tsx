"use client";

import Mark from "mark.js";
import { usePathname } from "next/navigation";
import { useEffect } from "react";
import { pagePath } from "@/lib/routes";

// After picking a search result, highlight the searched words on the page it
// opens: in <article> for docs and blog posts, in <main> otherwise.

const STORAGE_KEY = "qf-search-highlight";
const PICKED_EVENT = "qf-search-picked";

type Pending = { path: string; terms: string[]; isDocsOrBlog: boolean };

/** Remembers what to highlight on the page a picked result opens, which can be the current one. */
export function rememberHighlight(pending: Pending) {
  try {
    window.sessionStorage.setItem(STORAGE_KEY, JSON.stringify(pending));
  } catch {
    // Without storage the page opens without highlights.
  }
  window.dispatchEvent(new Event(PICKED_EVENT));
}

function takePending(path: string): Pending | null {
  try {
    const raw = window.sessionStorage.getItem(STORAGE_KEY);
    const pending = raw ? (JSON.parse(raw) as Pending) : null;
    if (pending?.path !== path) return null;
    window.sessionStorage.removeItem(STORAGE_KEY);
    return pending;
  } catch {
    return null;
  }
}

export default function SearchHighlight() {
  const pathname = pagePath(usePathname());
  useEffect(() => {
    const options = { ignoreJoiners: true };
    let mark: Mark | undefined;
    const highlight = () => {
      const pending = takePending(pathname);
      if (!pending) return;
      mark?.unmark(options);
      const root = document.querySelector<HTMLElement>(pending.isDocsOrBlog ? "article" : "main");
      if (!root || pending.terms.length === 0) return;
      mark = new Mark(root);
      mark.mark(pending.terms, options);
    };
    highlight();
    window.addEventListener(PICKED_EVENT, highlight);
    return () => {
      window.removeEventListener(PICKED_EVENT, highlight);
      mark?.unmark(options);
    };
  }, [pathname]);
  return null;
}

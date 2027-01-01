"use client";

import { useEffect } from "react";
import { pagePath } from "@/lib/routes";

/** The site's spelling of a path: lower case, single slashes, no trailing slash, space or ".html". */
const canonicalPath = (pathname: string) =>
  pagePath(
    pathname
      .toLowerCase()
      .replace(/\/{2,}/g, "/")
      .replace(/(?:%20|\/)+$/, "") || "/"
  );

/**
 * GitHub Pages matches URLs exactly, so /docs/intro/ and /Docs/Intro are unknown to it. When the
 * canonical spelling of the current URL is a page, go there. Only a URL that answers 200 is
 * followed, so this cannot loop.
 */
export default function NotFoundRedirect() {
  useEffect(() => {
    const { pathname, search, hash } = window.location;
    const target = canonicalPath(pathname);
    if (target === pathname) return;
    const abort = new AbortController();
    fetch(target, { method: "HEAD", signal: abort.signal })
      .then((response) => {
        if (response.ok) window.location.replace(target + search + hash);
      })
      .catch(() => {
        // Offline or navigated away: the 404 page stays.
      });
    return () => abort.abort();
  }, []);
  return null;
}

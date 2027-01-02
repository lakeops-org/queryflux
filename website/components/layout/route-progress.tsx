"use client";

import nprogress from "nprogress";
import { usePathname } from "next/navigation";
import { useEffect, useRef } from "react";
import { isPageUrl } from "@/lib/routes";

// A thin progress bar for page changes that take longer than 200ms
// (nprogress, no spinner). Next.js has no navigation-start event, so a
// navigation starts when an internal link is clicked or history moves.
nprogress.configure({ showSpinner: false });
const DELAY_MS = 200;

export default function RouteProgress() {
  const pathname = usePathname();
  const shownPath = useRef(pathname);
  const timer = useRef<number | undefined>(undefined);

  useEffect(() => {
    const start = () => {
      window.clearTimeout(timer.current);
      timer.current = window.setTimeout(() => nprogress.start(), DELAY_MS);
    };
    const onClick = (e: MouseEvent) => {
      if (e.button !== 0 || e.metaKey || e.ctrlKey || e.shiftKey || e.altKey) return;
      const a = (e.target as Element | null)?.closest?.("a[href]") as HTMLAnchorElement | null;
      // Sidebar categories without a page of their own only open and close.
      if (a?.matches(".menu__link--sublist-caret")) return;
      if (!a || (a.target && a.target !== "_self") || a.hasAttribute("download")) return;
      const url = new URL(a.href, window.location.href);
      if (url.origin !== window.location.origin || url.pathname === window.location.pathname)
        return;
      if (isPageUrl(url.pathname)) start();
    };
    // Moving between #anchors of the same page is a popstate event too.
    const onPopState = () => {
      if (window.location.pathname !== shownPath.current) start();
    };
    // In the capture phase, because links cancel the browser's own navigation.
    document.addEventListener("click", onClick, true);
    window.addEventListener("popstate", onPopState);
    return () => {
      document.removeEventListener("click", onClick, true);
      window.removeEventListener("popstate", onPopState);
    };
  }, []);

  useEffect(() => {
    shownPath.current = window.location.pathname;
    window.clearTimeout(timer.current);
    nprogress.done();
  }, [pathname]);

  return null;
}

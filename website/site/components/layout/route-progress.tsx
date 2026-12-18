"use client";

import nprogress from "nprogress";
import { usePathname } from "next/navigation";
import { useEffect, useRef } from "react";
import { isNextRoute } from "@/lib/routes";

// The thin progress bar Docusaurus showed when a page change took longer than
// 200ms (nprogress, no spinner). Next.js has no navigation-start event, so a
// navigation starts when an internal link is clicked or history moves.
nprogress.configure({ showSpinner: false });
const DELAY_MS = 200;

export default function RouteProgress() {
  const pathname = usePathname();
  const timer = useRef<number | undefined>(undefined);

  useEffect(() => {
    const start = () => {
      window.clearTimeout(timer.current);
      timer.current = window.setTimeout(() => nprogress.start(), DELAY_MS);
    };
    const onClick = (e: MouseEvent) => {
      if (e.defaultPrevented || e.button !== 0 || e.metaKey || e.ctrlKey || e.shiftKey || e.altKey)
        return;
      const a = (e.target as Element | null)?.closest?.("a[href]") as HTMLAnchorElement | null;
      if (!a || (a.target && a.target !== "_self") || a.hasAttribute("download")) return;
      const url = new URL(a.href, window.location.href);
      if (url.origin !== window.location.origin || url.pathname === window.location.pathname)
        return;
      if (isNextRoute(url.pathname)) start();
    };
    document.addEventListener("click", onClick);
    window.addEventListener("popstate", start);
    return () => {
      document.removeEventListener("click", onClick);
      window.removeEventListener("popstate", start);
    };
  }, []);

  useEffect(() => {
    window.clearTimeout(timer.current);
    nprogress.done();
  }, [pathname]);

  return null;
}

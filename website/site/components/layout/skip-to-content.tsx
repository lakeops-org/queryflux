"use client";

import { usePathname } from "next/navigation";
import { useEffect, useRef, type MouseEvent } from "react";

// Port of Docusaurus theme-common's SkipToContentLink (MIT, Copyright (c)
// Facebook, Inc. and its affiliates).

export const SKIP_TO_CONTENT_ID = "__docusaurus_skipToContent_fallback";

function programmaticFocus(el: HTMLElement) {
  el.setAttribute("tabindex", "-1");
  el.focus();
  el.removeAttribute("tabindex");
}

export default function SkipToContent() {
  const containerRef = useRef<HTMLDivElement>(null);
  const pathname = usePathname();
  const firstRender = useRef(true);
  // After a client-side navigation, put focus back at the top of the page so
  // the next Tab reaches this link first.
  useEffect(() => {
    if (firstRender.current) {
      firstRender.current = false;
      return;
    }
    if (containerRef.current && !window.location.hash) programmaticFocus(containerRef.current);
  }, [pathname]);
  const onClick = (e: MouseEvent) => {
    e.preventDefault();
    const target =
      document.querySelector<HTMLElement>("main:first-of-type") ??
      document.getElementById(SKIP_TO_CONTENT_ID);
    if (target) programmaticFocus(target);
  };
  return (
    <div ref={containerRef} role="region" aria-label="Skip to main content">
      <a className="skip-to-content" href={`#${SKIP_TO_CONTENT_ID}`} onClick={onClick}>
        Skip to main content
      </a>
    </div>
  );
}

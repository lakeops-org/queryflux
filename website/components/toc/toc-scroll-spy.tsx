"use client";

import clsx from "clsx";
import { useEffect, useRef, type ReactNode } from "react";
import styles from "./toc.module.css";

const ACTIVE_CLASS = "table-of-contents__link--active";

/** A heading inside a closed tab or <details> has no height; its visible container stands in. */
function visibleRect(element: Element): DOMRect {
  const rect = element.getBoundingClientRect();
  return rect.height === 0 && element.parentElement ? visibleRect(element.parentElement) : rect;
}

/**
 * The heading of the section being read: the first one below the navbar if it is in the top half
 * of the window, else the one before it.
 */
function currentHeading(headings: Element[]): Element | undefined {
  const navbarHeight = document.querySelector(".navbar")?.clientHeight ?? 0;
  const next = headings.findIndex((heading) => visibleRect(heading).top >= navbarHeight);
  if (next === -1) return headings.at(-1);
  const { top, bottom } = visibleRect(headings[next]);
  const inTopHalf = top > 0 && bottom < window.innerHeight / 2;
  return headings[inTopHalf ? next : next - 1];
}

export default function TocScrollSpy({
  children,
  className,
}: {
  children: ReactNode;
  className?: string;
}) {
  const ref = useRef<HTMLDivElement>(null);

  useEffect(() => {
    const links = [...(ref.current?.querySelectorAll<HTMLAnchorElement>("a[href^='#']") ?? [])];
    const update = () => {
      const headings = [...document.querySelectorAll("h2.anchor, h3.anchor")];
      const id = currentHeading(headings)?.id;
      for (const link of links) {
        link.classList.toggle(ACTIVE_CLASS, decodeURIComponent(link.hash.slice(1)) === id);
      }
    };
    update();
    document.addEventListener("scroll", update, { passive: true });
    window.addEventListener("resize", update);
    return () => {
      document.removeEventListener("scroll", update);
      window.removeEventListener("resize", update);
    };
  }, []);

  return (
    <div ref={ref} className={clsx(styles.tocDesktop, "thin-scrollbar", className)}>
      {children}
    </div>
  );
}

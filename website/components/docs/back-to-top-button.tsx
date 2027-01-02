"use client";

import clsx from "clsx";
import { useEffect, useState } from "react";
import styles from "./back-to-top-button.module.css";

/** Near the top there is nothing to go back to. */
const MIN_SCROLL_Y = 300;

/** Appears while the reader scrolls up, away from the top and the bottom of the page. */
export default function BackToTopButton() {
  const [shown, setShown] = useState(false);

  useEffect(() => {
    let lastY = window.scrollY;
    let jumpedToAnchor = false;
    const onScroll = () => {
      const y = window.scrollY;
      const scrolledUp = y < lastY;
      lastY = y;
      if (jumpedToAnchor) {
        jumpedToAnchor = false;
        return;
      }
      const atBottom = y + window.innerHeight >= document.documentElement.scrollHeight;
      if (!scrolledUp || y < MIN_SCROLL_Y) setShown(false);
      else if (!atBottom) setShown(true);
    };
    // Following a link to a heading above also scrolls up.
    const onClick = (event: MouseEvent) => {
      const link = event.target instanceof Element && event.target.closest("a[href*='#']");
      if (link) {
        jumpedToAnchor = true;
        setShown(false);
      }
    };
    window.addEventListener("scroll", onScroll, { passive: true });
    document.addEventListener("click", onClick);
    return () => {
      window.removeEventListener("scroll", onScroll);
      document.removeEventListener("click", onClick);
    };
  }, []);

  return (
    <button
      aria-label="Scroll back to top"
      className={clsx(
        "clean-btn back-to-top-button",
        styles.backToTopButton,
        shown && styles.backToTopButtonShow
      )}
      type="button"
      onClick={() => {
        const reduced = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
        window.scrollTo({ top: 0, behavior: reduced ? "auto" : "smooth" });
      }}
    />
  );
}

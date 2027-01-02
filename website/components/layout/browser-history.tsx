"use client";

import { usePathname } from "next/navigation";
import { useEffect, useRef } from "react";

/**
 * The current history entry. Its number is kept in its state; later entries have higher ones.
 * `guessed` marks a number this script worked out rather than read from the browser, which is
 * only right for entries it saw being added.
 */
let current = { position: 0, href: "", guessed: true };

/** The browser's own number for the current entry, where it has the Navigation API. */
function browserPosition(): number | undefined {
  const index = (window as { navigation?: { currentEntry?: { index?: number } } }).navigation
    ?.currentEntry?.index;
  return typeof index === "number" && index >= 0 ? index : undefined;
}

/** Numbers the current entry if it is new, and keeps the router's state in it. */
function numberEntry() {
  const { href } = window.location;
  const { state } = window.history;
  const fromBrowser = browserPosition();
  if (fromBrowser !== undefined) {
    if (state?.position !== fromBrowser || state?.guessed !== false) {
      window.history.replaceState({ ...state, position: fromBrowser, guessed: false }, "");
    }
    current = { position: fromBrowser, href, guessed: false };
    return;
  }
  // A link to the current #anchor replaces the entry and its state.
  const next = href === current.href ? current.position : current.position + 1;
  const position = state?.position ?? next;
  if (state?.position === undefined) {
    window.history.replaceState({ ...state, position, guessed: true }, "");
    current = { position, href, guessed: true };
    return;
  }
  current = { position, href, guessed: state.guessed !== false };
}

let closeMenu: (() => void) | undefined;

/** While `open`, the browser's Back and Forward call `close` instead of leaving the page. */
export function useBackToClose(open: boolean, close: () => void) {
  useEffect(() => {
    if (!open) return undefined;
    numberEntry();
    closeMenu = close;
    return () => {
      closeMenu = undefined;
    };
  }, [open, close]);
}

/**
 * Corrects what the router does with the browser's history:
 *  - Back and Forward close an open menu and stay on the page.
 *  - The browser itself follows links to #anchors and hashes typed in the address bar, and adds
 *    entries without the router's state. Next.js ignores such an entry when the visitor comes back
 *    to it from another page, and leaves the other page on screen. So it gets the state at once.
 *
 * Must stay in the root layout: effects run from the inside out, so its listener is added, and
 * called, before the router's.
 */
export default function BrowserHistory() {
  const pathname = usePathname();
  const shown = useRef({ pathname: "", state: null as unknown });
  // Set while Back or Forward waits for a page that has to be downloaded.
  const late = useRef(false);

  useEffect(() => {
    const onPopState = (event: PopStateEvent) => {
      const close = closeMenu;
      closeMenu = undefined;
      close?.();

      if (event.state !== null) {
        const fromBrowser = browserPosition();
        const position = fromBrowser ?? event.state.position;
        const moved = position - current.position;
        // Two guessed numbers can be apart by more than the move that was made, so moving back by
        // their difference could leave the page. Then the menu just closes and the move stands.
        const exact =
          fromBrowser !== undefined || (!current.guessed && event.state.guessed === false);
        if (close && moved && exact) {
          event.stopImmediatePropagation();
          // The router handles the event of this second move, back to the page it still shows.
          window.history.go(-moved);
        } else {
          numberEntry();
          late.current = false;
          if (window.location.pathname !== shown.current.pathname) {
            // A page in memory is on screen by the second frame, and the browser restores its scroll.
            requestAnimationFrame(() =>
              requestAnimationFrame(() => {
                late.current = window.location.pathname !== shown.current.pathname;
              })
            );
          }
        }
      } else if (window.location.pathname === shown.current.pathname) {
        // First the state of the page shown: the router may be loading another one already.
        window.history.replaceState(shown.current.state, "");
        window.history.replaceState(null, "", window.location.href);
        numberEntry();
      } else {
        // An entry from before this script ran, of another page than the one shown.
        window.location.reload();
      }
    };
    window.addEventListener("popstate", onPopState);
    return () => window.removeEventListener("popstate", onPopState);
  }, []);

  useEffect(() => {
    numberEntry();
    shown.current = {
      pathname: window.location.pathname,
      state: window.history.state,
    };
    // The browser restored the scroll before this page was there: go to its #anchor instead.
    if (late.current && window.location.hash) {
      document.getElementById(window.location.hash.slice(1))?.scrollIntoView();
    }
    late.current = false;
  }, [pathname]);

  return null;
}

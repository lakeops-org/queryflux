"use client";

import clsx from "clsx";
import { useEffect, useRef, useState } from "react";
import styles from "./code-block-buttons.module.css";

const COPIED_MS = 1000;

/** Copy and word-wrap buttons; they act on the <pre> right before them. */
export default function CodeBlockButtons() {
  const ref = useRef<HTMLDivElement>(null);
  const getPre = () => ref.current?.previousElementSibling as HTMLPreElement;
  const [isScrollable, setIsScrollable] = useState(false);
  const [isWrapped, setIsWrapped] = useState(false);
  const [isCopied, setIsCopied] = useState(false);

  // The word-wrap button shows only when a line is wider than the block. Wrapped code says
  // nothing about that, so the last answer stands until it is unwrapped.
  useEffect(() => {
    const pre = getPre();
    const observer = new ResizeObserver(() => {
      if (pre.querySelector("code")?.style.whiteSpace) return;
      setIsScrollable(pre.scrollWidth > pre.clientWidth);
    });
    observer.observe(pre);
    return () => observer.disconnect();
  }, []);

  useEffect(() => {
    if (!isCopied) return;
    const timeout = setTimeout(() => setIsCopied(false), COPIED_MS);
    return () => clearTimeout(timeout);
  }, [isCopied]);

  async function copy() {
    const lines = getPre().querySelectorAll(".token-line");
    await navigator.clipboard.writeText(Array.from(lines, (line) => line.textContent).join("\n"));
    setIsCopied(true);
  }

  function toggleWrap() {
    const code = getPre().querySelector("code")!;
    code.style.whiteSpace = isWrapped ? "" : "pre-wrap";
    code.style.overflowWrap = isWrapped ? "" : "anywhere";
    setIsWrapped(!isWrapped);
  }

  return (
    <div ref={ref} className={styles.buttonGroup}>
      {isScrollable && (
        <button
          type="button"
          className={clsx("clean-btn", isWrapped && styles.wordWrapButtonEnabled)}
          aria-label="Toggle word wrap"
          aria-pressed={isWrapped}
          title="Toggle word wrap"
          onClick={toggleWrap}
        >
          <svg className={styles.wordWrapButtonIcon} viewBox="0 0 24 24" aria-hidden="true">
            <path
              fill="currentColor"
              d="M4 19h6v-2H4v2zM20 5H4v2h16V5zm-3 6H4v2h13.25c1.1 0 2 .9 2 2s-.9 2-2 2H15v-2l-3 3l3 3v-2h2c2.21 0 4-1.79 4-4s-1.79-4-4-4z"
            />
          </svg>
        </button>
      )}
      <button
        type="button"
        className={clsx("clean-btn", styles.copyButton, isCopied && styles.copyButtonCopied)}
        aria-label={isCopied ? "Copied" : "Copy code to clipboard"}
        title="Copy"
        onClick={copy}
      >
        <span className={styles.copyButtonIcons} aria-hidden="true">
          <svg className={styles.copyButtonIcon} viewBox="0 0 24 24">
            <path
              fill="currentColor"
              d="M19,21H8V7H19M19,5H8A2,2 0 0,0 6,7V21A2,2 0 0,0 8,23H19A2,2 0 0,0 21,21V7A2,2 0 0,0 19,5M16,1H4A2,2 0 0,0 2,3V17H4V3H16V1Z"
            />
          </svg>
          <svg className={styles.copyButtonSuccessIcon} viewBox="0 0 24 24">
            <path fill="currentColor" d="M21,7L9,19L3.5,13.5L4.91,12.09L9,16.17L19.59,5.59L21,7Z" />
          </svg>
        </span>
      </button>
    </div>
  );
}

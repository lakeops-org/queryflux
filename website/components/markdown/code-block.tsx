import clsx from "clsx";
import type { CSSProperties } from "react";
import styles from "./code-block.module.css";
import CodeBlockButtons from "./code-block-buttons";
import { codeColors, highlight } from "./highlight";

const colorVariables = {
  "--prism-color": codeColors.color,
  "--prism-background-color": codeColors.backgroundColor,
} as CSSProperties;

type CodeBlockProps = { code: string; language?: string; title?: string };

/** Fenced code, highlighted at build time. */
export default function CodeBlock({ code, language = "text", title }: CodeBlockProps) {
  return (
    <div
      className={clsx(`language-${language}`, styles.codeBlockContainer, "code-block")}
      style={colorVariables}
    >
      {title && <div className={clsx("codeBlockTitle", styles.codeBlockTitle)}>{title}</div>}
      <div className={styles.codeBlockContent}>
        {/* Focusable, so that wide code can be scrolled with the keyboard. */}
        <pre
          tabIndex={0}
          className={clsx("prism-code", `language-${language}`, styles.codeBlock, "thin-scrollbar")}
          style={codeColors as CSSProperties}
        >
          <code className={styles.codeBlockLines}>
            {highlight(code, language).map((line, i) => (
              <div key={i} className="token-line" style={{ color: codeColors.color }}>
                {line.map(({ text, ...token }, j) => (
                  <span key={j} {...token}>
                    {text}
                  </span>
                ))}
                <br />
              </div>
            ))}
          </code>
        </pre>
        <CodeBlockButtons />
      </div>
    </div>
  );
}

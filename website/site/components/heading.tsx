import clsx from "clsx";
import type { HTMLAttributes, ReactNode } from "react";

type HeadingTag = "h1" | "h2" | "h3" | "h4" | "h5" | "h6";

export type HeadingProps = HTMLAttributes<HTMLHeadingElement> & {
  as: HeadingTag;
  children?: ReactNode;
};

/**
 * Heading with the same output as Docusaurus's `@theme/Heading`: an h2–h6 with
 * an id gets the sticky-navbar scroll offset and a "#" anchor link; an h1 or
 * a heading without id is rendered as-is.
 */
export default function Heading({ as: As, id, ...props }: HeadingProps) {
  if (As === "h1" || !id) {
    return <As {...props} />;
  }
  const label = `Direct link to ${typeof props.children === "string" ? props.children : id}`;
  return (
    <As
      {...props}
      className={clsx("anchor", "anchor-target-sticky-navbar", props.className)}
      id={id}
    >
      {props.children}
      <a className="hash-link" href={`#${id}`} aria-label={label} title={label} translate="no">
        {"​"}
      </a>
    </As>
  );
}

import NextLink from "next/link";
import type { AnchorHTMLAttributes, Ref } from "react";
import { isInternalUrl, isPageUrl, withoutTrailingSlash } from "@/lib/routes";

export type LinkProps = AnchorHTMLAttributes<HTMLAnchorElement> & {
  /** Internal path or external URL (same as `href`). */
  to?: string;
  href?: string;
  ref?: Ref<HTMLAnchorElement>;
};

/**
 * Link for site and external URLs. External links open in a new tab with
 * `noopener noreferrer`, internal links lose any trailing slash, and links to
 * pages navigate client-side.
 */
export default function Link({ to, href, ...props }: LinkProps) {
  const raw = to ?? href;
  const internal = isInternalUrl(raw);
  const target = raw && internal ? withoutTrailingSlash(raw) : raw;
  const isAnchor = target?.startsWith("#") ?? false;
  const opensElsewhere = Boolean(props.target) && props.target !== "_self";
  if (!target || !internal || opensElsewhere || isAnchor || !isPageUrl(target)) {
    return (
      <a
        href={target}
        {...(raw && !internal ? { target: "_blank", rel: "noopener noreferrer" } : {})}
        {...props}
      />
    );
  }
  return <NextLink href={target} {...props} />;
}

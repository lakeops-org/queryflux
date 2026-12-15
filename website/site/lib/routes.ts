import hybrid from "./hybrid-routes.json";

const HAS_PROTOCOL = /^(?:\w*:|\/\/)/;

/** Same rule as Docusaurus `isInternalUrl`: no protocol and not protocol-relative. */
export function isInternalUrl(url: string | undefined): url is string {
  return typeof url !== "undefined" && !HAS_PROTOCOL.test(url);
}

/**
 * queryflux.dev URLs never end with a slash (except "/"). Same as Docusaurus
 * `applyTrailingSlash` with `trailingSlash: false`.
 */
export function withoutTrailingSlash(url: string): string {
  if (!url.startsWith("/")) return url;
  const [pathAndQuery, hash] = splitOnce(url, "#");
  const [pathname, query] = splitOnce(pathAndQuery, "?");
  const clean = pathname === "/" ? "/" : pathname.replace(/\/+$/, "") || "/";
  return clean + (query !== undefined ? `?${query}` : "") + (hash !== undefined ? `#${hash}` : "");
}

function splitOnce(s: string, sep: string): [string, string | undefined] {
  const i = s.indexOf(sep);
  return i === -1 ? [s, undefined] : [s.slice(0, i), s.slice(i + 1)];
}

const OWNED: readonly string[] = hybrid.routes;

/**
 * Whether the Next.js site serves this path. While Docusaurus still serves
 * other sections, links to those must be plain page loads.
 */
export function isNextRoute(url: string): boolean {
  const pathname = splitOnce(splitOnce(url, "#")[0], "?")[0];
  return OWNED.some((r) =>
    r.endsWith("*") ? pathname.startsWith(r.slice(0, -1)) : pathname === r
  );
}

/** React Router v5 NavLink matching (non-exact): the path or any path below it. */
export function isPathActive(pathname: string, to: string): boolean {
  const target = withoutTrailingSlash(to);
  if (target === "/") return pathname === "/";
  return pathname === target || pathname.startsWith(`${target}/`);
}

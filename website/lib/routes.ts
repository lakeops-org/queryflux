const HAS_PROTOCOL = /^(?:\w*:|\/\/)/;

/** No protocol and not protocol-relative. */
export function isInternalUrl(url: string | undefined): url is string {
  return url !== undefined && !HAS_PROTOCOL.test(url);
}

/**
 * queryflux.dev URLs never end with a slash (except "/").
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

/** Whether a site URL is a page, which navigates client-side, and not a file such as a feed or an image. */
export function isPageUrl(url: string): boolean {
  const pathname = splitOnce(splitOnce(url, "#")[0], "?")[0];
  return pathname.startsWith("/") && !/\.(?:xml|txt|json|png|jpe?g|svg|webp|pdf)$/.test(pathname);
}

/**
 * The site's URL path of a page, whatever way it was opened: GitHub Pages also serves
 * /docs/intro as /docs/intro.html. Compare paths from the browser only in this form.
 */
export function pagePath(pathname: string): string {
  return withoutTrailingSlash(pathname).replace(/(\/index)?\.html$/, "") || "/";
}

/** Whether a nav link is current: its path or any path below it. */
export function isPathActive(pathname: string, to: string): boolean {
  const target = withoutTrailingSlash(to);
  if (target === "/") return pathname === "/";
  return pathname === target || pathname.startsWith(`${target}/`);
}

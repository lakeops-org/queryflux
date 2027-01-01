import { SITE_URL } from "@/lib/site";

/**
 * URL tags for the site root, written out because Next.js metadata renders
 * "https://queryflux.dev" without the trailing slash the site has always used.
 * React places these elements in <head>.
 */
export function RootPageUrls() {
  const url = `${SITE_URL}/`;
  return (
    <>
      <link rel="canonical" href={url} />
      <link rel="alternate" href={url} hrefLang="en" />
      <link rel="alternate" href={url} hrefLang="x-default" />
      <meta property="og:url" content={url} />
    </>
  );
}

/** Blog feed discovery links on every page, with the same relative URLs as before. */
export function FeedLinks() {
  return (
    <>
      <link
        rel="alternate"
        type="application/rss+xml"
        href="/blog/rss.xml"
        title="QueryFlux RSS Feed"
      />
      <link
        rel="alternate"
        type="application/atom+xml"
        href="/blog/atom.xml"
        title="QueryFlux Atom Feed"
      />
    </>
  );
}

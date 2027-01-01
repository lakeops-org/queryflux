import type { Metadata } from "next";
import { socialImage } from "./og/cards";
import { SITE_NAME, SITE_URL, TWITTER_HANDLE, absoluteUrl } from "./site";

/** Default description for pages that don't set one. */
const SITE_DESCRIPTION =
  "Open-source SQL proxy and router in Rust: one endpoint for tools and AI agents across Trino, DuckDB, StarRocks and more, with routing and guardrails.";

const SITE_KEYWORDS =
  "QueryFlux, SQL proxy, query router, AI agents, MCP, Trino, DuckDB, StarRocks, PostgreSQL, MySQL, Arrow Flight, sqlglot, lakehouse, LakeOps, Rust";

/** Indexable pages. Don't add a googlebot tag: it would contradict noindex pages. */
const ROBOTS_INDEX = "index, follow, max-image-preview:large, max-snippet:-1, max-video-preview:-1";
const ROBOTS_NOINDEX = "noindex, follow";

export type PageSeoInput = {
  /** Page title without the " | QueryFlux" suffix. */
  title: string;
  /** Title for social cards, when it differs from the page title. */
  socialTitle?: string;
  /** Meta description; defaults to the site description (then no og:description). */
  description?: string;
  /** Path of the page, e.g. "/community". Used for canonical, og:url and hreflang. */
  pathname: string;
  keywords?: string;
  noindex?: boolean;
  /** The page has a Markdown version at its URL plus ".md" (see lib/page-markdown.ts). */
  markdown?: boolean;
  /** Makes the page an og:type "article" with these article:* tags. */
  article?: { publishedTime: string; modifiedTime: string; authors: string[]; tags: string[] };
  /**
   * Full social card, used by the home and community pages: twitter:url, twitter:title and
   * twitter:description.
   */
  fullSocialCard?: boolean;
};

function fullTitle(title: string): string {
  return `${title} | ${SITE_NAME}`;
}

/** The title, description, canonical, robots and social tags of one page. */
export function pageMetadata(input: PageSeoInput): Metadata {
  const url = absoluteUrl(input.pathname);
  const isRoot = input.pathname === "/";
  const title = fullTitle(input.title);
  const image = socialImage(input.pathname);
  const imageUrl = absoluteUrl(image.path);
  return {
    title: { absolute: title },
    description: input.description ?? SITE_DESCRIPTION,
    keywords: input.keywords ?? SITE_KEYWORDS,
    robots: input.noindex ? ROBOTS_NOINDEX : ROBOTS_INDEX,
    // The site root keeps its trailing slash ("https://queryflux.dev/"), which
    // Next.js metadata would drop: RootPageUrls renders those tags instead.
    ...(isRoot
      ? {}
      : {
          alternates: {
            canonical: url,
            languages: { en: url, "x-default": url },
            ...(input.markdown ? { types: { "text/markdown": `${url}.md` } } : {}),
          },
        }),
    openGraph: {
      siteName: SITE_NAME,
      locale: "en_US",
      ...(input.article
        ? {
            type: "article" as const,
            publishedTime: input.article.publishedTime,
            modifiedTime: input.article.modifiedTime,
            authors: input.article.authors,
            tags: input.article.tags,
          }
        : { type: "website" as const }),
      ...(isRoot ? {} : { url }),
      title: input.socialTitle ? fullTitle(input.socialTitle) : title,
      ...(input.description ? { description: input.description } : {}),
      images: [
        {
          url: imageUrl,
          type: image.type,
          width: image.width,
          height: image.height,
          alt: image.alt,
        },
      ],
    },
    twitter: {
      card: "summary_large_image",
      site: TWITTER_HANDLE,
      images: [{ url: imageUrl, alt: image.alt }],
      ...(input.fullSocialCard
        ? { title, ...(input.description ? { description: input.description } : {}) }
        : {}),
    },
    ...(input.fullSocialCard ? { other: { "twitter:url": url } } : {}),
  };
}

export const SITE_METADATA_BASE = new URL(SITE_URL);

import type { Metadata } from "next";
import { DEFAULT_OG_IMAGE, SITE_NAME, SITE_URL, absoluteUrl } from "./site";

/** Default description for pages that don't set one. */
export const SITE_DESCRIPTION =
  "Open-source SQL proxy and router in Rust: one endpoint for tools and AI agents across Trino, DuckDB, StarRocks and more, with routing and guardrails.";

export const SITE_KEYWORDS =
  "QueryFlux, SQL proxy, query router, AI agents, MCP, Trino, DuckDB, StarRocks, PostgreSQL, MySQL, Arrow Flight, sqlglot, lakehouse, LakeOps, Rust";

/** Indexable pages. Don't add a googlebot tag: it would contradict noindex pages. */
export const ROBOTS_INDEX =
  "index, follow, max-image-preview:large, max-snippet:-1, max-video-preview:-1";
export const ROBOTS_NOINDEX = "noindex, follow";

/** Alt text of the default social image. */
export const DEFAULT_OG_IMAGE_ALT = "QueryFlux multi-engine query routing overview";

export type SocialImage = { path: string; type: string; width: number; height: number };

export type PageSeoInput = {
  /** Page title without the " | QueryFlux" suffix. */
  title: string;
  /** Meta description; defaults to the site description (then no og:description). */
  description?: string;
  /** Path of the page, e.g. "/community". Used for canonical, og:url and hreflang. */
  pathname: string;
  keywords?: string;
  image?: SocialImage;
  /** Alt text for the social image (default: the site's). */
  imageAlt?: string;
  noindex?: boolean;
  /**
   * Full social card, as the Docusaurus `PageSeo` component wrote for the
   * home and community pages: twitter:url, twitter:title and
   * twitter:description, with the page title as the image alt text.
   */
  fullSocialCard?: boolean;
};

export function fullTitle(title: string): string {
  return `${title} | ${SITE_NAME}`;
}

/** Metadata for one page, matching what the Docusaurus site emitted. */
export function pageMetadata(input: PageSeoInput): Metadata {
  const url = absoluteUrl(input.pathname);
  const isRoot = input.pathname === "/";
  const title = fullTitle(input.title);
  const image = input.image ?? DEFAULT_OG_IMAGE;
  const imageUrl = absoluteUrl(image.path);
  const imageAlt = input.fullSocialCard ? title : (input.imageAlt ?? DEFAULT_OG_IMAGE_ALT);
  return {
    title: { absolute: title },
    description: input.description ?? SITE_DESCRIPTION,
    keywords: input.keywords ?? SITE_KEYWORDS,
    robots: input.noindex ? ROBOTS_NOINDEX : ROBOTS_INDEX,
    // The site root keeps its trailing slash ("https://queryflux.dev/"), which
    // Next.js metadata would drop: RootPageUrls renders those tags instead.
    ...(isRoot ? {} : { alternates: { canonical: url, languages: { en: url, "x-default": url } } }),
    openGraph: {
      siteName: SITE_NAME,
      locale: "en_US",
      type: "website",
      ...(isRoot ? {} : { url }),
      title,
      ...(input.description ? { description: input.description } : {}),
      images: [
        {
          url: imageUrl,
          type: image.type,
          width: image.width,
          height: image.height,
          alt: imageAlt,
        },
      ],
    },
    twitter: {
      card: "summary_large_image",
      site: "@lakeops",
      images: [{ url: imageUrl, alt: imageAlt }],
      ...(input.fullSocialCard
        ? { title, ...(input.description ? { description: input.description } : {}) }
        : {}),
    },
    ...(input.fullSocialCard ? { other: { "twitter:url": url } } : {}),
  };
}

export const SITE_METADATA_BASE = new URL(SITE_URL);

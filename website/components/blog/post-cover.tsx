"use client";

import { COVER_IMAGE, coverSrcSet } from "@/lib/cover-images";

/** Width of the cover on the page: the article column. */
const SIZES = "(max-width: 996px) calc(100vw - 2rem), min(65vw, 51rem)";

/**
 * The cover at the top of a post. A client component so that prefetching a post, as /blog does for
 * every card in view, doesn't download its full-size cover too.
 */
export default function PostCover({ src, alt }: { src: string; alt: string }) {
  return (
    <img
      className="blog-post-hero"
      src={src}
      srcSet={coverSrcSet(src)}
      sizes={SIZES}
      alt={alt}
      fetchPriority="high"
      width={COVER_IMAGE.width}
      height={COVER_IMAGE.height}
    />
  );
}

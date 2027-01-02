/** Size and type every post cover is made in. */
export const COVER_IMAGE = { type: "image/jpeg", width: 1280, height: 720 } as const;

/** Widths, in pixels, that blog covers are resized to for the cards on /blog. */
export const COVER_WIDTHS = [480, 720, 960, 1280];

/** "/img/blog/x-hero.jpg" at 720px -> "/img/covers/x-hero-720.webp", made by app/img/covers. */
export function coverUrl(image: string, width: number): string {
  const name = image.slice(image.lastIndexOf("/") + 1).replace(/\.\w+$/, "");
  return `/img/covers/${name}-${width}.webp`;
}

export function coverSrcSet(image: string): string {
  return COVER_WIDTHS.map((width) => `${coverUrl(image, width)} ${width}w`).join(", ");
}

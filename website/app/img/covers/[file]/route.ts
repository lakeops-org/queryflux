import path from "node:path";
import sharp from "sharp";
import { getPosts } from "@/lib/content/blog";
import { SITE_DIR } from "@/lib/content/files";
import { COVER_WIDTHS, coverUrl } from "@/lib/cover-images";

export const dynamic = "force-static";
export const dynamicParams = false;

const covers = () =>
  getPosts().flatMap(({ image }) =>
    image ? COVER_WIDTHS.map((width) => ({ image, width, url: coverUrl(image, width) })) : []
  );

export function generateStaticParams() {
  return covers().map(({ url }) => ({ file: path.basename(url) }));
}

/** A post's cover as a smaller WebP image, for the cards on /blog. */
export async function GET(_request: Request, { params }: { params: Promise<{ file: string }> }) {
  const { file } = await params;
  const cover = covers().find(({ url }) => path.basename(url) === file);
  if (!cover) return new Response(null, { status: 404 });
  const webp = await sharp(path.join(SITE_DIR, "public", cover.image))
    .resize({ width: cover.width, withoutEnlargement: true })
    .webp({ quality: 82 })
    .toBuffer();
  return new Response(new Uint8Array(webp), { headers: { "Content-Type": "image/webp" } });
}

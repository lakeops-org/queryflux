import { readFileSync } from "node:fs";
import path from "node:path";
import { ImageResponse } from "next/og";
import SocialCard from "@/components/og/social-card";
import { SITE_DIR } from "@/lib/content/files";
import { CARD_SIZE, getCards } from "@/lib/og/cards";

export const dynamic = "force-static";
export const dynamicParams = false;

/** ["docs", "intro.png"] for the card at /og/docs/intro.png. */
export function generateStaticParams() {
  return getCards().map((card) => ({ slug: card.path.split("/").slice(2) }));
}

// The site's own fonts, Latin only and at one weight each, because ImageResponse reads neither
// WOFF2 nor variable fonts. Manrope also maps the non-breaking hyphen to its hyphen.
const font = (file: string) => readFileSync(path.join(SITE_DIR, "lib/og/fonts", file));
const fonts = [
  { name: "Manrope", data: font("manrope-latin-700.ttf"), weight: 700 as const },
  { name: "Inter", data: font("inter-latin-500.ttf"), weight: 500 as const },
];

export async function GET(_request: Request, { params }: { params: Promise<{ slug: string[] }> }) {
  const imagePath = `/og/${(await params).slug.join("/")}`;
  const card = getCards().find((candidate) => candidate.path === imagePath);
  if (!card) return new Response(null, { status: 404 });
  return new ImageResponse(<SocialCard {...card} />, { ...CARD_SIZE, fonts });
}

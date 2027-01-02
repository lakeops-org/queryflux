import { readFileSync } from "node:fs";
import path from "node:path";
import { SITE_DIR } from "@/lib/content/files";

/** Width and height an SVG in public/ declares, or undefined when it has none. */
export function svgSize(src: string): { width: string; height: string } | undefined {
  if (!src.startsWith("/") || !src.endsWith(".svg")) return undefined;
  const svg = readFileSync(path.join(SITE_DIR, "public", src), "utf8");
  const tag = svg.match(/<svg[^>]*>/)?.[0] ?? "";
  const width = tag.match(/\swidth="(\d+)"/)?.[1];
  const height = tag.match(/\sheight="(\d+)"/)?.[1];
  return width && height ? { width, height } : undefined;
}

import { getMarkdownPages } from "@/lib/page-markdown";
import { absoluteUrl } from "@/lib/site";

/**
 * Docs pages and blog posts as Markdown. "next build" writes them to out/markdown/docs/intro.md, and
 * scripts/finish-export.mjs moves them next to the pages: /docs/intro.md. (The dev server has them
 * only under /markdown.)
 */
export const dynamic = "force-static";
export const dynamicParams = false;

export function generateStaticParams() {
  return [...getMarkdownPages().keys()].map((page) => ({ path: `${page.slice(1)}.md`.split("/") }));
}

export async function GET(_request: Request, { params }: { params: Promise<{ path: string[] }> }) {
  const page = `/${(await params).path.join("/").replace(/\.md$/, "")}`;
  const markdown = getMarkdownPages().get(page)?.();
  if (!markdown) return new Response("Not found", { status: 404 });
  return new Response(`${markdown}\n\n---\n\nAll QueryFlux pages: ${absoluteUrl("/llms.txt")}\n`, {
    headers: { "Content-Type": "text/markdown; charset=utf-8" },
  });
}

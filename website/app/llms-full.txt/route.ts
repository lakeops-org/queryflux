import { getMarkdownPages } from "@/lib/page-markdown";
import { absoluteUrl } from "@/lib/site";

export const dynamic = "force-static";

/** The full text of everything /llms.txt links to, in one file. */
export function GET() {
  const intro = `# QueryFlux: docs and blog in full

> The docs of the latest QueryFlux release and every blog post. Index with a summary of each page: ${absoluteUrl("/llms.txt")}`;
  const pages = [...getMarkdownPages().values()].map((markdown) => markdown());
  return new Response([intro, ...pages].join("\n\n---\n\n") + "\n");
}

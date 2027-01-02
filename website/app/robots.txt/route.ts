import { absoluteUrl } from "@/lib/site";

export const dynamic = "force-static";

// A route handler rather than robots.ts, which cannot write comments.
export function GET() {
  return new Response(`# Every page may be crawled. Pages kept out of search (/docs/next/, older doc
# versions, blog tags/archive/authors) carry a noindex meta tag, and Google
# only sees that tag on pages it is allowed to crawl. The other .txt files hold
# the data the site loads when you move between pages, not pages of their own.
# LLM index: ${absoluteUrl("/llms.txt")}, full text: ${absoluteUrl("/llms-full.txt")}

User-agent: *
Allow: /
Allow: /llms.txt
Allow: /llms-full.txt
Disallow: /*.txt

Sitemap: ${absoluteUrl("/sitemap.xml")}
`);
}

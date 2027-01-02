import { blogFeedXml } from "@/lib/feed";

export const dynamic = "force-static";

export async function GET() {
  return new Response(await blogFeedXml("rss"), {
    headers: { "Content-Type": "application/rss+xml; charset=utf-8" },
  });
}

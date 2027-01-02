import { blogFeedXml } from "@/lib/feed";

export const dynamic = "force-static";

export async function GET() {
  return new Response(await blogFeedXml("atom"), {
    headers: { "Content-Type": "application/atom+xml; charset=utf-8" },
  });
}

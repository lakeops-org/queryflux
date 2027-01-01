import { readSkill } from "@/lib/agent-skill";

export const dynamic = "force-static";

export function GET() {
  return new Response(readSkill().source, {
    headers: { "Content-Type": "text/markdown; charset=utf-8" },
  });
}

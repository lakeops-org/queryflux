import { createHash } from "node:crypto";
import { readSkill } from "@/lib/agent-skill";

export const dynamic = "force-static";

/** Agent Skills discovery (v0.2.0), for "npx skills add https://queryflux.dev". */
export function GET() {
  const { name, description, source } = readSkill();
  return Response.json({
    $schema: "https://schemas.agentskills.io/discovery/0.2.0/schema.json",
    skills: [
      {
        name,
        type: "skill-md",
        description,
        url: `/.well-known/agent-skills/${name}/SKILL.md`,
        digest: `sha256:${createHash("sha256").update(source).digest("hex")}`,
      },
    ],
  });
}

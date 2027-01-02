import { readFileSync } from "node:fs";
import path from "node:path";
import { SITE_DIR } from "./content/files";
import { parseFrontMatter } from "./content/front-matter.mjs";

/** The skill in the repository's skills/ folder, which the site also publishes. */
const SKILL_FILE = path.join(SITE_DIR, "../skills/queryflux/SKILL.md");

export function readSkill(): { name: string; description: string; source: string } {
  const source = readFileSync(SKILL_FILE, "utf8");
  const { name, description } = parseFrontMatter(source).data;
  if (typeof name !== "string" || typeof description !== "string") {
    throw new Error(`${SKILL_FILE}: add a name and a description`);
  }
  return { name, description, source };
}

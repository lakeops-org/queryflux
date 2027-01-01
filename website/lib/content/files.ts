import { readFileSync, readdirSync } from "node:fs";
import path from "node:path";
import matter from "gray-matter";

/** The folder holding docs/, versioned_docs/, blog/ and public/. */
export const SITE_DIR = process.cwd();

export type SourceFile = {
  /** Path from the site folder, e.g. "docs/intro.md". */
  sourcePath: string;
  data: Record<string, unknown>;
  /** The text after the front matter. */
  body: string;
};

/**
 * Markdown files below a folder, as paths from that folder ("quickstart/oidc.md"), sorted.
 * Names become URLs, so files with spaces in their names are left out.
 */
export function listMarkdown(dir: string): string[] {
  return readdirSync(path.join(SITE_DIR, dir), { recursive: true, encoding: "utf8" })
    .map((p) => p.split(path.sep).join("/"))
    .filter((p) => /^\S+\.mdx?$/.test(p))
    .sort();
}

export function readSource(sourcePath: string): SourceFile {
  const source = readFileSync(path.join(SITE_DIR, sourcePath), "utf8");
  try {
    const { data, content } = matter(source);
    return { sourcePath, data, body: content };
  } catch (error) {
    throw new Error(`${sourcePath}: the front matter is not valid YAML: ${error}`);
  }
}

/** A front matter field that holds a list, or undefined when it is not set. */
export function readList({ data, sourcePath }: SourceFile, field: string): string[] | undefined {
  const value = data[field];
  if (value === undefined || value === null) return undefined;
  if (!Array.isArray(value)) throw new Error(`${sourcePath}: write "${field}" as a list: [a, b]`);
  return value as string[];
}

export function readJson<T>(sourcePath: string): T {
  return JSON.parse(readFileSync(path.join(SITE_DIR, sourcePath), "utf8")) as T;
}

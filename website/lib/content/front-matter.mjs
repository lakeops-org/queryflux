import { load } from "js-yaml";

/**
 * Splits a Markdown file into its front matter, the YAML between the first two `---` lines, and
 * the text after it.
 *
 * @param {string} source
 * @returns {{ data: Record<string, unknown>; body: string }}
 */
export function parseFrontMatter(source) {
  const match = source.match(/^\uFEFF?---[ \t]*\r?\n(?:([\s\S]*?)\r?\n)?---[ \t]*(?:\r?\n|$)/);
  if (!match) return { data: {}, body: source };
  const data = match[1]?.trim() ? (load(match[1]) ?? {}) : {};
  if (typeof data !== "object" || Array.isArray(data)) throw new Error("expected key: value lines");
  return {
    data: /** @type {Record<string, unknown>} */ (data),
    body: source.slice(match[0].length),
  };
}

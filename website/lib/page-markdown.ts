import { dateModified, getPosts, type Post } from "@/lib/content/blog";
import { getDocs, type Doc } from "@/lib/content/docs";
import { getLatestVersion } from "@/lib/docs-versions";
import { resolveLink } from "@/lib/markdown/links";
import { absoluteUrl } from "@/lib/site";

// The docs of the latest release and the blog posts as Markdown, for AI assistants: each one at its
// page's URL plus ".md", and all of them in /llms-full.txt.

/** The docs of the latest release that search engines may list. */
export function listedDocs(): Doc[] {
  return [...getDocs(getLatestVersion()).values()].filter((doc) => !doc.unlisted);
}

const FENCE = /^\s*(`{3,}|~{3,})/;
const ADMONITION = /^\s*:{3,}([a-z]+)[ \t]*(?:\[(.*)\]|(.*?))\s*$/;

const attribute = (tag: string, name: string) =>
  tag.match(new RegExp(`\\s${name}="([^"]*)"`))?.[1] ?? "";

/** Runs `edit` on the text between code blocks, and leaves the code as it is. */
function outsideCode(source: string, edit: (text: string) => string): string {
  const parts: { code: boolean; lines: string[] }[] = [{ code: false, lines: [] }];
  let fence: string | undefined;
  for (const line of source.split("\n")) {
    const marker = line.match(FENCE)?.[1];
    if (!fence && marker) {
      fence = marker;
      parts.push({ code: true, lines: [line] });
      continue;
    }
    parts[parts.length - 1].lines.push(line);
    if (fence && marker?.startsWith(fence) && line.trim() === marker) {
      fence = undefined;
      parts.push({ code: false, lines: [] });
    }
  }
  return parts
    .map(({ code, lines }) => (code ? lines.join("\n") : edit(lines.join("\n"))))
    .join("\n");
}

/** The source of a page as plain Markdown: full URLs, and no MDX components, HTML or comments. */
function toMarkdown(body: string, sourcePath: string): string {
  const url = (target: string) => {
    const resolved = resolveLink(target, sourcePath);
    return resolved.startsWith("/") ? absoluteUrl(resolved) : resolved;
  };
  const markdown = outsideCode(body, (text) =>
    text
      .replace(/<!--[\s\S]*?-->/g, "")
      .replace(/<DocCard\b([^>]*)>([\s\S]*?)<\/DocCard>/g, (_, attributes, children) => {
        const link = `[${attribute(attributes, "title")}](${attribute(attributes, "to")})`;
        return `- ${link}: ${children.replace(/\s+/g, " ").trim()}`;
      })
      .replace(/<img\b[^>]*>/g, (tag) => `![${attribute(tag, "alt")}](${attribute(tag, "src")})`)
      .replace(/<a\s[^>]*href="([^"]*)"[^>]*>([\s\S]*?)<\/a>/g, "[$2]($1)")
      .replace(/<code>([\s\S]*?)<\/code>/g, "`$1`")
      .replace(/<\/?(?:DocCards|figure|figcaption|div|span|p|br|center)\b[^>]*>/g, "")
      .split("\n")
      .map((line) => {
        if (/^\s*:{3,}\s*$/.test(line)) return "";
        const [, type, bracketed, title] = line.match(ADMONITION) ?? [];
        if (!type) return line;
        return `**${bracketed || title || type[0].toUpperCase() + type.slice(1)}**\n`;
      })
      .join("\n")
      .replace(/^[ \t]+(?=(?:!\[|- \[))/gm, "")
      .replace(/(\]\()([^()\s]+)((?:\s+"[^"]*")?\))/g, (_, open, target, close) =>
        [open, url(target), close].join("")
      )
  );
  return markdown.replace(/\n{3,}/g, "\n\n").trim();
}

export function docToMarkdown(doc: Doc): string {
  const body = toMarkdown(doc.body, doc.sourcePath);
  const [, heading, rest] = body.match(/^# (.+)\n([\s\S]*)$/) ?? [undefined, doc.title, body];
  return [
    `# ${heading}`,
    `URL: ${absoluteUrl(doc.path)}`,
    `QueryFlux version: ${doc.version.name}`,
    rest.trim(),
  ].join("\n\n");
}

export function postToMarkdown(post: Post): string {
  const day = (date: Date) => date.toISOString().slice(0, 10);
  return [
    `# ${post.title}`,
    `URL: ${absoluteUrl(post.path)}`,
    `By ${post.authors.map(({ name }) => name).join(", ")}. Published ${day(post.date)}, updated ${day(dateModified(post))}.`,
    toMarkdown(post.body, post.sourcePath),
  ].join("\n\n");
}

/** Every page with a Markdown version, by its URL path. */
export function getMarkdownPages(): Map<string, () => string> {
  return new Map([
    ...listedDocs().map((doc) => [doc.path, () => docToMarkdown(doc)] as const),
    ...getPosts().map((post) => [post.path, () => postToMarkdown(post)] as const),
  ]);
}

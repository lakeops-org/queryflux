import GithubSlugger from "github-slugger";
import type { Element } from "hast";
import type { Code, Heading, Nodes, Parent, PhrasingContent, Root } from "mdast";
import type { ContainerDirective } from "mdast-util-directive";
import type { MdxJsxFlowElement, MdxJsxTextElement } from "mdast-util-mdx-jsx";
import { visit } from "unist-util-visit";
import type { VFile } from "vfile";
import { resolveLink } from "./links";
import { svgSize } from "./svg-size";
import type { TocItem } from "./types";

const ADMONITIONS = new Set(["note", "tip", "info", "warning", "caution", "danger"]);

/** What the plugin learns about a page while transforming it. */
export type PageOutline = { heading?: string; toc: TocItem[] };

/**
 * Prepares a parsed page for rendering: admonitions become the elements that
 * components/markdown/mdx-components.tsx renders, headings get ids, links point to pages,
 * images get loading hints.
 * Fills `outline` along the way.
 */
export function remarkPage({ sourcePath, outline }: { sourcePath: string; outline: PageOutline }) {
  return (root: Root, file: VFile) => {
    restoreColonText(root, String(file));
    const slugger = new GithubSlugger();
    visit(root, (node) => {
      switch (node.type) {
        case "heading":
          addHeading(node, slugger, outline);
          break;
        case "containerDirective":
          if (!ADMONITIONS.has(node.name)) {
            throw new Error(`${sourcePath}: unknown admonition ":::${node.name}"`);
          }
          toAdmonition(node);
          break;
        case "link":
        case "definition":
          node.url = resolveLink(node.url, sourcePath);
          break;
        case "mdxJsxFlowElement":
        case "mdxJsxTextElement":
          for (const attribute of node.attributes) {
            if (attribute.type === "mdxJsxAttribute" && attribute.name === "class") {
              attribute.name = "className";
            }
          }
          if (node.name === "img") addImageHints(node);
          break;
      }
    });
    wrapTitle(root);
  };
}

/** Turns fenced code into a <codeBlock> element, with the title from its info string. */
export function codeToHast(_state: unknown, node: Code): Element {
  const title = node.meta?.match(/title=(["'])(.*?)\1/)?.[2];
  return {
    type: "element",
    tagName: "codeBlock",
    properties: { code: node.value, language: node.lang?.toLowerCase(), title },
    children: [],
  };
}

/**
 * Only `:::` blocks have a meaning here. Prose such as "localhost:trino" also parses as a
 * directive, so everything else goes back to the text it was written as.
 */
function restoreColonText(root: Root, source: string) {
  visit(root, (node, index, parent) => {
    if (node.type !== "textDirective" && node.type !== "leafDirective") return;
    const { start, end } = node.position!;
    const text = { type: "text" as const, value: source.slice(start.offset, end.offset) };
    parent!.children[index!] =
      node.type === "textDirective" ? text : { type: "paragraph", children: [text] };
  });
}

function addHeading(node: Heading, slugger: GithubSlugger, outline: PageOutline) {
  const text = textOf(node);
  const id = slugger.slug(text);
  node.data = { ...node.data, hProperties: { id } };
  if (node.depth === 1) outline.heading ??= text;
  if (node.depth === 2 || node.depth === 3) {
    outline.toc.push({ id, level: node.depth, html: inlineHtml(node.children) });
  }
}

/** Loads an image when it is near the screen, and gives an SVG its size so the page doesn't shift. */
function addImageHints(node: MdxJsxFlowElement | MdxJsxTextElement) {
  const valueOf = (name: string) =>
    node.attributes.find((a) => a.type === "mdxJsxAttribute" && a.name === name)?.value;
  const src = valueOf("src");
  const size = typeof src === "string" ? svgSize(src) : undefined;
  const hints = { loading: "lazy", decoding: "async", ...size };
  for (const [name, value] of Object.entries(hints)) {
    if (!valueOf(name)) node.attributes.push({ type: "mdxJsxAttribute", name, value });
  }
}

/** Nests the title and the content in elements of their own; `hName` is the element rendered. */
function toAdmonition(node: ContainerDirective) {
  const [first, ...rest] = node.children;
  const hasTitle = first?.type === "paragraph" && first.data?.directiveLabel === true;
  const content = hasTitle ? rest : node.children;
  node.data = { hName: "admonition", hProperties: { type: node.name } };
  node.children = [
    {
      type: "paragraph",
      data: { hName: "admonitionHeading", hProperties: { type: node.name } },
      children: hasTitle ? first.children : [{ type: "text", value: node.name }],
    },
    { type: "blockquote", data: { hName: "admonitionContent" }, children: content },
  ];
}

/** Puts the page's leading "# " heading in a <header>. */
function wrapTitle(root: Root) {
  const index = root.children.findIndex((node) => node.type === "heading");
  const title = root.children[index];
  if (title?.type !== "heading" || title.depth !== 1) return;
  root.children[index] = { type: "blockquote", data: { hName: "header" }, children: [title] };
}

const isParent = (node: Nodes): node is Nodes & Parent => "children" in node;

function textOf(node: Nodes): string {
  if ("value" in node) return node.value;
  return isParent(node) ? node.children.map(textOf).join("") : "";
}

const INLINE_TAGS: Partial<Record<Nodes["type"], string>> = {
  emphasis: "em",
  strong: "strong",
  delete: "del",
};

/** The text of a heading with its inline formatting, without its links. */
function inlineHtml(nodes: PhrasingContent[]): string {
  return nodes
    .map((node) => {
      if (node.type === "inlineCode") return `<code>${escapeHtml(node.value)}</code>`;
      if (!("children" in node)) return escapeHtml(textOf(node));
      const html = inlineHtml(node.children as PhrasingContent[]);
      const tag = INLINE_TAGS[node.type];
      return tag ? `<${tag}>${html}</${tag}>` : html;
    })
    .join("")
    .trim();
}

function escapeHtml(text: string): string {
  return text.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
}

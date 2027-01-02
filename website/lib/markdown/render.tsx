import { evaluate } from "@mdx-js/mdx";
import type { ReactNode } from "react";
import * as runtime from "react/jsx-runtime";
import remarkDirective from "remark-directive";
import remarkGfm from "remark-gfm";
import { createMdxComponents } from "@/components/markdown/mdx-components";
import { preprocess } from "./preprocess";
import { codeToHast, remarkPage, type PageOutline } from "./remark-page";
import type { MarkdownContext, TocItem } from "./types";

export type RenderedMarkdown = {
  content: ReactNode;
  toc: TocItem[];
  /**
   * Text of the leading "# " heading. `content` already shows it, as <header><h1>; when it is
   * missing, the page renders its own title above the content.
   */
  heading?: string;
};

/** Renders Markdown/MDX at build time. */
export async function renderMarkdown(
  source: string,
  { sourcePath, docsBasePath }: MarkdownContext
): Promise<RenderedMarkdown> {
  const outline: PageOutline = { toc: [] };
  const { default: Content } = await evaluate(
    { value: preprocess(source), path: sourcePath },
    {
      ...runtime,
      format: "mdx",
      remarkPlugins: [remarkGfm, remarkDirective, [remarkPage, { sourcePath, outline }]],
      remarkRehypeOptions: { handlers: { code: codeToHast } },
    }
  );
  return { content: <Content components={createMdxComponents(docsBasePath)} />, ...outline };
}

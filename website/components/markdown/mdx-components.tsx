import type { MDXComponents } from "mdx/types";
import Heading from "@/components/heading";
import Link from "@/components/link";
import { Admonition, AdmonitionContent, AdmonitionHeading } from "./admonition";
import CodeBlock from "./code-block";
import { DocCard, DocCards, type DocCardProps } from "./doc-cards";
import List from "./list";
import Table from "./table";

/** What Markdown elements render as, and the components content can use without importing them. */
export function createMdxComponents(docsBasePath = "/docs"): MDXComponents {
  return {
    h1: (props) => <Heading as="h1" {...props} />,
    h2: (props) => <Heading as="h2" {...props} />,
    h3: (props) => <Heading as="h3" {...props} />,
    h4: (props) => <Heading as="h4" {...props} />,
    h5: (props) => <Heading as="h5" {...props} />,
    h6: (props) => <Heading as="h6" {...props} />,
    a: Link,
    ul: List,
    table: Table,
    // eslint-disable-next-line jsx-a11y/alt-text -- alt comes from the content
    img: (props) => <img decoding="async" loading="lazy" {...props} />,
    codeBlock: CodeBlock,
    admonition: Admonition,
    admonitionHeading: AdmonitionHeading,
    admonitionContent: AdmonitionContent,
    DocCards,
    DocCard: ({ to, ...props }: DocCardProps) => (
      <DocCard to={to.replace(/^\/docs(?=\/)/, docsBasePath)} {...props} />
    ),
  };
}

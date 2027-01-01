/** An h2 or h3 of a page, for the "On this page" list. */
export type TocItem = { id: string; level: 2 | 3; /** Inline HTML of the heading. */ html: string };

export type MarkdownContext = {
  /** File being rendered, e.g. "docs/quickstart/oidc.md"; relative .md links resolve from it. */
  sourcePath: string;
  /** URL prefix of the docs version being rendered; <DocCard to="/docs/…"> is moved onto it. */
  docsBasePath?: string;
};

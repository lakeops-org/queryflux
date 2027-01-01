import "./prism-global";
import "prismjs/components/prism-rust";
import "prismjs/components/prism-yaml";
import "prismjs/components/prism-bash";
import "prismjs/components/prism-python";
import { Prism, normalizeTokens, themes, type Token } from "prism-react-renderer";
import type { CSSProperties } from "react";

const theme = themes.nightOwl;

/** Text and background colour of a code block. */
export const codeColors = theme.plain;

type HighlightedToken = { className: string; style?: CSSProperties; text: string };

function tokenStyle({ types, empty }: Token, language: string): CSSProperties | undefined {
  const style: CSSProperties = empty ? { display: "inline-block" } : {};
  for (const type of types) {
    for (const rule of theme.styles) {
      const applies = !rule.languages || rule.languages.includes(language);
      if (applies && rule.types.includes(type)) Object.assign(style, rule.style);
    }
  }
  return Object.keys(style).length > 0 ? style : undefined;
}

/** Splits code into lines of coloured tokens; a language without a grammar stays plain text. */
export function highlight(code: string, language: string): HighlightedToken[][] {
  const grammar = Prism.languages[language];
  const lines = normalizeTokens(grammar ? Prism.tokenize(code, grammar) : [code]);
  return lines.map((line) =>
    line.map((token) => ({
      className: `token ${token.types.join(" ")}`,
      style: tokenStyle(token, language),
      // An empty line is a lone "\n"; the <br> that ends each line already breaks it.
      text: token.content === "\n" ? "" : token.content,
    }))
  );
}

const FENCE = /^\s*(`{3,}|~{3,})/;
const ADMONITION_WITH_TITLE = /^(\s*:{3,}[a-z]+)[ \t]+(\S.*?)\s*$/;
// Inline code comes first, so a comment shown as code stays.
const HTML_COMMENT = /(?<![\\`])(`+)(?!`).*?[^`]\1(?!`)|<!--.*?-->/g;

/**
 * Rewrites the syntax MDX does not read: `:::tip A title` becomes `:::tip[A title]`, and one-line
 * HTML comments such as `<!-- truncate -->` are dropped. Code fences are left alone.
 */
export function preprocess(source: string): string {
  let fence: string | undefined;
  return source
    .split("\n")
    .map((line) => {
      const marker = line.match(FENCE)?.[1];
      if (fence) {
        if (marker?.startsWith(fence) && line.trim() === marker) fence = undefined;
        return line;
      }
      if (marker) {
        fence = marker;
        return line;
      }
      return line
        .replace(ADMONITION_WITH_TITLE, "$1[$2]")
        .replace(HTML_COMMENT, (match) => (match.startsWith("`") ? match : ""));
    })
    .join("\n");
}

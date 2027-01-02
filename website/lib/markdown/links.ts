import path from "node:path";
import { getPosts } from "@/lib/content/blog";
import { getAllDocs } from "@/lib/content/docs";

let pageBySource: Map<string, string> | undefined;

/** URL path of the page made from a content file, e.g. "docs/intro.md" → "/docs/next/intro". */
function findPage(sourcePath: string): string | undefined {
  pageBySource ??= new Map(
    [...getAllDocs(), ...getPosts()].map((page) => [page.sourcePath, page.path])
  );
  return pageBySource.get(sourcePath);
}

const isRelative = (url: string) => !/^(?:[a-z][a-z\d+.-]*:|\/|#)/i.test(url);

/**
 * Turns a link to another content file ("./oidc.md", "../operations/hub#pools") into the URL of
 * its page. Docs link within their own version because the files of a version link to each other.
 * Links to nowhere throw, which fails the build. Other links are returned as written.
 */
export function resolveLink(url: string, sourcePath: string): string {
  if (!isRelative(url)) return url;
  const [, target, suffix] = url.match(/^([^?#]*)(.*)$/s)!;
  // Only a query or nothing at all ("?view=raw") points at the page itself.
  const file = target
    ? path.posix.join(path.posix.dirname(sourcePath), decodeURI(target))
    : sourcePath;
  const page = findPage(file) ?? findPage(`${file}.md`);
  if (!page) throw new Error(`${sourcePath}: broken link "${url}" (no page is made from ${file})`);
  return page + suffix;
}

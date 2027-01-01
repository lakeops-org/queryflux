import { readFileSync } from "node:fs";
import path from "node:path";
import matter from "gray-matter";
import { SITE_DIR, listMarkdown, readList, readSource } from "./files";
import { lastUpdated } from "./git-dates";

export const BLOG_TITLE = "QueryFlux blog";
export const BLOG_DESCRIPTION =
  "Why QueryFlux exists, how it works, and how teams run SQL for tools and AI agents across many engines.";

export type Author = { key: string; name: string; title?: string; url?: string; imageUrl?: string };
export type Tag = { label: string; slug: string; path: string };

export type Post = {
  slug: string;
  /** "/blog/<slug>" */
  path: string;
  sourcePath: string;
  title: string;
  /** Title for the browser tab and search results, when the post's own title says too little there. */
  seoTitle?: string;
  /** Meta description, for search results and social cards. */
  description?: string;
  /** The text on the blog index and in the feeds: "summary" in the front matter, or the description. */
  summary?: string;
  /** Publication date (UTC midnight), from the file name. */
  date: Date;
  authors: Author[];
  tags: Tag[];
  keywords?: string[];
  /** Site path of the cover image. */
  image?: string;
  /** Minutes at 200 words a minute, rounded up. */
  readingMinutes: number;
  lastUpdated?: Date;
  /** Markdown source without front matter; the text before the truncate marker is the excerpt. */
  body: string;
  excerpt: string;
};

const TRUNCATE = /<!--\s*truncate\s*-->/;

function readAuthors(): Map<string, Author> {
  const yaml = readFileSync(path.join(SITE_DIR, "blog/authors.yml"), "utf8");
  const { data } = matter(`---\n${yaml}\n---\n`);
  return new Map(
    Object.entries(data as Record<string, Record<string, string>>).map(([key, a]) => [
      key,
      { key, name: a.name, title: a.title, url: a.url, imageUrl: a.image_url },
    ])
  );
}

function tagFor(label: string): Tag {
  const slug = label
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-|-$/g, "");
  return { label, slug, path: `/blog/tags/${slug}` };
}

const WORDS_PER_MINUTE = 200;
const wordSegmenter = new Intl.Segmenter("en", { granularity: "word" });

function readingMinutes(text: string): number {
  let words = 0;
  for (const { isWordLike } of wordSegmenter.segment(text)) {
    if (isWordLike) words += 1;
  }
  return Math.ceil(words / WORDS_PER_MINUTE);
}

/** Front matter paths are relative to public/ ("img/blog/cover.jpg"). */
function sitePath(image: string): string {
  return `/${image.replace(/^\//, "")}`;
}

let posts: Post[] | undefined;

/** Published posts, newest first. */
export function getPosts(): Post[] {
  if (posts) return posts;
  const authors = readAuthors();
  posts = listMarkdown("blog")
    .map((file) => readSource(`blog/${file}`))
    .filter(({ data }) => data.draft !== true && data.unlisted !== true)
    .map((source): Post => {
      const { data, body, sourcePath } = source;
      const name = sourcePath.match(/(\d{4}-\d{2}-\d{2})-(.+)\.mdx?$/);
      if (!name) throw new Error(`${sourcePath}: post file names start with YYYY-MM-DD-`);
      if (!TRUNCATE.test(body)) throw new Error(`${sourcePath}: add a <!-- truncate --> marker`);
      if (!data.title) throw new Error(`${sourcePath}: add a title`);
      const date = new Date(`${name[1]}T00:00:00.000Z`);
      if (Number.isNaN(date.getTime())) throw new Error(`${sourcePath}: ${name[1]} is not a date`);
      const slug = (data.slug as string | undefined) ?? name[2];
      return {
        slug,
        path: `/blog/${slug}`,
        sourcePath,
        title: data.title as string,
        seoTitle: data.seo_title as string | undefined,
        description: data.description as string | undefined,
        summary: (data.summary ?? data.description) as string | undefined,
        date,
        authors: (readList(source, "authors") ?? []).map((key) => {
          const author = authors.get(key);
          if (!author) throw new Error(`${sourcePath}: unknown author "${key}"`);
          return author;
        }),
        tags: (readList(source, "tags") ?? []).map(tagFor),
        keywords: readList(source, "keywords"),
        image: data.image ? sitePath(data.image as string) : undefined,
        readingMinutes: readingMinutes(body),
        lastUpdated: lastUpdated(sourcePath),
        body,
        excerpt: body.split(TRUNCATE)[0],
      };
    })
    .sort((a, b) => b.date.getTime() - a.date.getTime());
  const sources = new Map<string, string>();
  for (const { slug, sourcePath } of posts) {
    const other = sources.get(slug);
    if (other) throw new Error(`${sourcePath}: ${other} already has the slug "${slug}"`);
    sources.set(slug, sourcePath);
  }
  // The smaller copies of a cover are named after its file (see lib/cover-images.ts).
  const covers = new Map<string, string>();
  for (const { image, sourcePath } of posts) {
    if (!image) continue;
    const name = path.parse(image).name;
    const other = covers.get(name) ?? image;
    if (other !== image) throw new Error(`${sourcePath}: rename ${image}, ${other} has its name`);
    covers.set(name, image);
  }
  return posts;
}

/** The last edit, or the publication date for a post that was finished before it. */
export function dateModified({ date, lastUpdated }: Post): Date {
  return lastUpdated && lastUpdated > date ? lastUpdated : date;
}

/** The post's first tag, used as its category on the blog index. */
export function categoryOf(post: Post): string {
  return post.tags[0]?.label ?? "Posts";
}

/** Every tag in use with its posts, by label. */
export function getTags(): { tag: Tag; posts: Post[] }[] {
  const tags = new Map<string, { tag: Tag; posts: Post[] }>();
  for (const post of getPosts()) {
    for (const tag of post.tags) {
      const entry = tags.get(tag.slug) ?? { tag, posts: [] };
      entry.posts.push(post);
      tags.set(tag.slug, entry);
    }
  }
  return [...tags.values()].sort((a, b) => a.tag.label.localeCompare(b.tag.label));
}

/** Every author with a post, with the number of posts, by name. */
export function getAuthors(): { author: Author; postCount: number }[] {
  const authors = new Map<string, { author: Author; postCount: number }>();
  for (const author of getPosts().flatMap((post) => post.authors)) {
    const entry = authors.get(author.key) ?? { author, postCount: 0 };
    entry.postCount += 1;
    authors.set(author.key, entry);
  }
  return [...authors.values()].sort((a, b) => a.author.name.localeCompare(b.author.name));
}

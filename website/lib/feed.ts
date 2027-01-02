import { Feed } from "feed";
import { BLOG_DESCRIPTION, getPosts, type Post } from "./content/blog";
import { renderFeedHtml } from "./feed-html";
import { renderMarkdown } from "./markdown/render";
import { FAVICON_PATH, SITE_NAME, absoluteUrl } from "./site";

type FeedFormat = "rss" | "atom";

async function feedItem(post: Post, format: FeedFormat) {
  const link = absoluteUrl(post.path);
  const { content } = await renderMarkdown(post.body, { sourcePath: post.sourcePath });
  return {
    // Without a separate id, the link identifies the post.
    link,
    title: post.title,
    description: post.summary,
    date: post.date,
    // An RSS <author> must be an email address; Atom takes a name and a URL.
    author: format === "atom" ? post.authors.map(({ name, url }) => ({ name, link: url })) : [],
    // Atom reads "term", RSS reads "name".
    category: post.tags.map(({ label }) => ({ name: label, term: label })),
    content: await renderFeedHtml(content, link),
  };
}

/** The blog feed as XML, with the full content of every post, newest first. */
export async function blogFeedXml(format: FeedFormat): Promise<string> {
  const posts = getPosts();
  const blogUrl = absoluteUrl("/blog");
  const feed = new Feed({
    id: blogUrl,
    link: blogUrl,
    title: `${SITE_NAME} Blog`,
    description: BLOG_DESCRIPTION,
    language: "en",
    favicon: absoluteUrl(FAVICON_PATH),
    updated: posts[0].date,
    feedLinks: { rss: absoluteUrl("/blog/rss.xml"), atom: absoluteUrl("/blog/atom.xml") },
  });
  const items = await Promise.all(posts.map((post) => feedItem(post, format)));
  items.forEach((item) => feed.addItem(item));
  return format === "rss" ? feed.rss2() : feed.atom1();
}

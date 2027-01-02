import {
  BLOG_DESCRIPTION,
  BLOG_TITLE,
  dateModified,
  getPosts,
  type Author,
  type Post,
} from "./content/blog";
import { PUBLISHER_ID, WEBSITE_ID, breadcrumbListJsonLd } from "./json-ld";
import { absoluteUrl } from "./site";

const BLOG_URL = absoluteUrl("/blog");
const BLOG_ID = `${BLOG_URL}#blog`;

function person(author: Author) {
  return {
    "@type": "Person",
    name: author.name,
    ...(author.title ? { description: author.title } : {}),
    ...(author.url ? { url: author.url } : {}),
    ...(author.imageUrl ? { image: absoluteUrl(author.imageUrl) } : {}),
  };
}

function coverImage(post: Post) {
  if (!post.image) return {};
  const url = absoluteUrl(post.image);
  return {
    image: {
      "@type": "ImageObject",
      "@id": url,
      url,
      contentUrl: url,
      caption: `title image for the blog post: ${post.title}`,
    },
  };
}

function blogPosting(post: Post) {
  const url = absoluteUrl(post.path);
  const authors = post.authors.map(person);
  return {
    "@type": "BlogPosting",
    "@id": `${url}#article`,
    mainEntityOfPage: url,
    url,
    headline: post.title,
    name: post.title,
    description: post.description,
    datePublished: post.date.toISOString(),
    dateModified: dateModified(post).toISOString(),
    inLanguage: "en",
    author: authors.length === 1 ? authors[0] : authors,
    publisher: { "@id": PUBLISHER_ID },
    ...coverImage(post),
    keywords: post.keywords ?? [],
  };
}

/** schema.org Blog, for the blog index. */
export function blogJsonLd() {
  return {
    "@context": "https://schema.org",
    "@type": "Blog",
    "@id": BLOG_ID,
    mainEntityOfPage: BLOG_URL,
    url: BLOG_URL,
    name: BLOG_TITLE,
    description: BLOG_DESCRIPTION,
    inLanguage: "en",
    isPartOf: { "@id": WEBSITE_ID },
    publisher: { "@id": PUBLISHER_ID },
    blogPost: getPosts().map(blogPosting),
  };
}

/** schema.org BlogPosting, for a post page. */
export function blogPostJsonLd(post: Post) {
  return {
    "@context": "https://schema.org",
    ...blogPosting(post),
    isPartOf: { "@type": "Blog", "@id": BLOG_ID, name: BLOG_TITLE },
  };
}

/** The breadcrumbs of a post page, or of the blog index without a post. */
export function blogBreadcrumbsJsonLd(post?: Post) {
  return breadcrumbListJsonLd([
    { name: "Blog", path: "/blog" },
    ...(post ? [{ name: post.title, path: post.path }] : []),
  ]);
}

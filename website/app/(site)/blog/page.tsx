import { FeaturedPost, type PostSummary } from "@/components/blog/post-card";
import PostGrid from "@/components/blog/post-grid";
import styles from "@/components/blog/blog-index.module.css";
import JsonLd from "@/components/json-ld";
import { blogBreadcrumbsJsonLd, blogJsonLd } from "@/lib/blog-json-ld";
import { BLOG_DESCRIPTION, categoryOf, getPosts } from "@/lib/content/blog";
import { pageMetadata } from "@/lib/seo";

export const metadata = pageMetadata({
  title: "Blog: SQL routing, AI agents and lakehouses",
  description:
    "Posts from the QueryFlux team on routing SQL across engines, giving AI agents safe data access, Snowflake offload, row-level security and Apache Ossie.",
  pathname: "/blog",
});

export default function BlogIndexPage() {
  const posts = getPosts().map((post, index): PostSummary => ({
    path: post.path,
    title: post.title,
    description: post.summary,
    date: post.date,
    authorNames: post.authors.map(({ name }) => name).join(", "),
    category: categoryOf(post),
    image: post.image,
    index,
  }));
  return (
    <main className={styles.page}>
      <JsonLd data={blogJsonLd()} />
      <JsonLd data={blogBreadcrumbsJsonLd()} />
      <div className={styles.inner}>
        <header className={styles.header}>
          <h1 className={styles.title}>
            The QueryFlux Blog<span>.</span>
          </h1>
          <p className={styles.subtitle}>{BLOG_DESCRIPTION}</p>
        </header>
        <FeaturedPost post={posts[0]} />
        <PostGrid posts={posts} />
      </div>
    </main>
  );
}

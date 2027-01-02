import type { Metadata } from "next";
import BlogLayout from "@/components/blog/blog-layout";
import PostCover from "@/components/blog/post-cover";
import PostFooter from "@/components/blog/post-footer";
import PostHeader from "@/components/blog/post-header";
import PostPager from "@/components/blog/post-pager";
import JsonLd from "@/components/json-ld";
import { DesktopToc } from "@/components/toc/table-of-contents";
import { blogBreadcrumbsJsonLd, blogPostJsonLd } from "@/lib/blog-json-ld";
import { dateModified, getPosts } from "@/lib/content/blog";
import { renderMarkdown } from "@/lib/markdown/render";
import { pageMetadata } from "@/lib/seo";

type Props = { params: Promise<{ slug: string }> };

export const dynamicParams = false;

export function generateStaticParams() {
  return getPosts().map(({ slug }) => ({ slug }));
}

/** The post with its neighbours; only slugs from generateStaticParams are rendered. */
async function findPost({ params }: Props) {
  const { slug } = await params;
  const posts = getPosts();
  const index = posts.findIndex((post) => post.slug === slug);
  return { post: posts[index], newer: posts[index - 1], older: posts[index + 1] };
}

export async function generateMetadata(props: Props): Promise<Metadata> {
  const { post } = await findPost(props);
  return pageMetadata({
    title: post.seoTitle ?? post.title,
    socialTitle: post.title,
    description: post.description,
    pathname: post.path,
    keywords: post.keywords?.join(","),
    markdown: true,
    article: {
      publishedTime: post.date.toISOString(),
      modifiedTime: dateModified(post).toISOString(),
      authors: post.authors.flatMap(({ url }) => url ?? []),
      tags: post.tags.map(({ label }) => label),
    },
  });
}

export default async function BlogPostPage(props: Props) {
  const { post, newer, older } = await findPost(props);
  const { content, toc } = await renderMarkdown(post.body, { sourcePath: post.sourcePath });
  return (
    <BlogLayout className="blog-post-page" aside={toc.length > 0 && <DesktopToc toc={toc} />}>
      <JsonLd data={blogPostJsonLd(post)} />
      <JsonLd data={blogBreadcrumbsJsonLd(post)} />
      <article>
        <PostHeader post={post} />
        {post.image && <PostCover src={post.image} alt={post.title} />}
        <div className="markdown">{content}</div>
        <PostFooter post={post} />
      </article>
      <PostPager newer={newer} older={older} />
    </BlogLayout>
  );
}

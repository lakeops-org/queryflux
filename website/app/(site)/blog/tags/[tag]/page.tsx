import type { Metadata } from "next";
import BlogLayout from "@/components/blog/blog-layout";
import PostExcerpt from "@/components/blog/post-excerpt";
import Link from "@/components/link";
import { getTags } from "@/lib/content/blog";
import { pageMetadata } from "@/lib/seo";

type Props = { params: Promise<{ tag: string }> };

export const dynamicParams = false;

export function generateStaticParams() {
  return getTags().map(({ tag }) => ({ tag: tag.slug }));
}

/** Only tags from generateStaticParams are rendered, so the tag always exists. */
async function findTag({ params }: Props) {
  const { tag: slug } = await params;
  const { tag, posts } = getTags().find((entry) => entry.tag.slug === slug)!;
  const count = posts.length === 1 ? "One post" : `${posts.length} posts`;
  return { tag, posts, title: `${count} tagged with "${tag.label}"` };
}

export async function generateMetadata(props: Props): Promise<Metadata> {
  const { tag, title } = await findTag(props);
  return pageMetadata({ title, pathname: tag.path, noindex: true });
}

export default async function TagPage(props: Props) {
  const { posts, title } = await findTag(props);
  return (
    <BlogLayout>
      <header className="margin-bottom--xl">
        <h1>{title}</h1>
        <Link to="/blog/tags">View All Tags</Link>
      </header>
      {posts.map((post) => (
        <PostExcerpt key={post.slug} post={post} />
      ))}
    </BlogLayout>
  );
}

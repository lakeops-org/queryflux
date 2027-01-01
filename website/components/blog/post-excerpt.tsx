import Link from "@/components/link";
import type { Post } from "@/lib/content/blog";
import { renderMarkdown } from "@/lib/markdown/render";
import styles from "./post-excerpt.module.css";
import PostHeader from "./post-header";
import { InlineTags } from "./tag";

/** A post in a list: header, the text before the truncate marker and a "Read more" link. */
export default async function PostExcerpt({ post }: { post: Post }) {
  const { content } = await renderMarkdown(post.excerpt, { sourcePath: post.sourcePath });
  return (
    <article className="margin-bottom--xl">
      <PostHeader post={post} inList />
      <div className="markdown">{content}</div>
      <footer className={`row ${styles.footer}`}>
        <div className="col col--9">
          <InlineTags tags={post.tags} />
        </div>
        <div className="col text--right col--3">
          <Link to={post.path} aria-label={`Read more about ${post.title}`}>
            <b>Read more</b>
          </Link>
        </div>
      </footer>
    </article>
  );
}

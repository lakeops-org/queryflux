import clsx from "clsx";
import Link from "@/components/link";
import type { Post } from "@/lib/content/blog";
import AuthorCard from "./author";
import PostDate from "./post-date";
import styles from "./post-header.module.css";

function readingTime(minutes: number): string {
  return minutes === 1 ? "One min read" : `${minutes} min read`;
}

/** Title, date, reading time and authors. In a list the title is an h2 linking to the post. */
export default function PostHeader({ post, inList }: { post: Post; inList?: boolean }) {
  return (
    <header>
      {inList ? (
        <h2 className={styles.title}>
          <Link to={post.path}>{post.title}</Link>
        </h2>
      ) : (
        <h1 className={styles.title}>{post.title}</h1>
      )}
      <div className={clsx(styles.info, "margin-vert--md")}>
        <PostDate date={post.date} format="long" />
        {" · "}
        {readingTime(post.readingMinutes)}
      </div>
      {post.authors.length > 0 && (
        <div className="margin-top--md margin-bottom--sm row">
          {post.authors.map((author) => (
            <div
              key={author.key}
              className={clsx(
                "col",
                post.authors.length === 1 ? "col--12" : "col--6",
                styles.author
              )}
            >
              <AuthorCard author={author} />
            </div>
          ))}
        </div>
      )}
    </header>
  );
}

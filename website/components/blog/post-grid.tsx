"use client";

import clsx from "clsx";
import { useState } from "react";
import { PostCard, type PostSummary } from "./post-card";
import styles from "./blog-index.module.css";

const ALL = "All posts";

function countByCategory(posts: PostSummary[]): [string, number][] {
  const counts = new Map<string, number>();
  for (const { category } of posts) counts.set(category, (counts.get(category) ?? 0) + 1);
  return [...counts].sort(([a], [b]) => a.localeCompare(b));
}

/**
 * Category filters and the card grid. "All posts" leaves out the newest post,
 * which is featured above; a category lists all of its posts.
 */
export default function PostGrid({ posts }: { posts: PostSummary[] }) {
  const [active, setActive] = useState(ALL);
  const filters: [string, number][] = [[ALL, posts.length], ...countByCategory(posts)];
  const shown =
    active === ALL ? posts.slice(1) : posts.filter(({ category }) => category === active);

  return (
    <>
      <div className={styles.filters} role="group" aria-label="Filter posts by category">
        {filters.map(([name, count]) => (
          <button
            key={name}
            type="button"
            aria-pressed={active === name}
            className={clsx(styles.filter, active === name && styles.filterActive)}
            onClick={() => setActive(name)}
          >
            {name}
            <span className={styles.filterCount}>{count}</span>
          </button>
        ))}
      </div>
      <p className={styles.count}>
        {shown.length} {shown.length === 1 ? "article" : "articles"}
      </p>
      <div className={styles.grid}>
        {shown.map((post) => (
          <PostCard key={post.path} post={post} />
        ))}
      </div>
    </>
  );
}

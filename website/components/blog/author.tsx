import clsx from "clsx";
import type { ReactNode } from "react";
import Link from "@/components/link";
import type { Author } from "@/lib/content/blog";
import styles from "./author.module.css";

function AuthorLink({
  author,
  className,
  children,
}: {
  author: Author;
  className?: string;
  children: ReactNode;
}) {
  if (!author.url) return children;
  return (
    <Link href={author.url} className={className}>
      {children}
    </Link>
  );
}

/**
 * Author photo, name and title. The authors page passes `postCount`, which
 * makes the name a heading, enlarges the block and shows the count.
 */
export default function AuthorCard({ author, postCount }: { author: Author; postCount?: number }) {
  const listed = postCount !== undefined;
  const Name = listed ? "h2" : "span";
  return (
    <div className={clsx("avatar margin-bottom--sm", listed && styles.large)}>
      {author.imageUrl && (
        <AuthorLink author={author} className="avatar__photo-link">
          <img
            className={clsx("avatar__photo", styles.photo)}
            src={author.imageUrl}
            alt={author.name}
            width={48}
            height={48}
            loading="lazy"
          />
        </AuthorLink>
      )}
      <div className={clsx("avatar__intro", styles.details)}>
        <div className="avatar__name">
          <AuthorLink author={author}>
            <Name className={styles.name} translate="no">
              {author.name}
            </Name>
          </AuthorLink>
          {listed && <span className={styles.postCount}>{postCount}</span>}
        </div>
        {author.title && (
          <small className={styles.title} title={author.title}>
            {author.title}
          </small>
        )}
      </div>
    </div>
  );
}

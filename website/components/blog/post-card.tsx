import clsx from "clsx";
import Link from "@/components/link";
import PostDate from "./post-date";
import styles from "./blog-index.module.css";
import { coverSrcSet } from "@/lib/cover-images";

/** Width of a cover on the page: see .featured and .grid in the stylesheet. */
const FEATURED_SIZES = "(max-width: 996px) calc(100vw - 2rem), min(45vw, 38rem)";
const CARD_SIZES =
  "(max-width: 640px) calc(100vw - 2rem), (max-width: 996px) 47vw, min(30vw, 26rem)";

/** What a card shows of a post; small enough to send to the browser for filtering. */
export type PostSummary = {
  path: string;
  title: string;
  description?: string;
  date: Date;
  authorNames: string;
  category: string;
  image?: string;
  /** Position on the index, newest first; picks the generated cover's colors. */
  index: number;
};

/** The post's cover image, or a generated one with its category and the wordmark. */
function Cover({ post, large }: { post: PostSummary; large?: boolean }) {
  if (post.image) {
    return (
      <div className={clsx(styles.cover, styles.coverImage, large && styles.coverLarge)}>
        {/* Decorative: the title is in the same link. */}
        <img
          src={post.image}
          srcSet={coverSrcSet(post.image)}
          sizes={large ? FEATURED_SIZES : CARD_SIZES}
          alt=""
          loading={large ? "eager" : "lazy"}
          fetchPriority={large ? "high" : "auto"}
          width={1200}
          height={675}
        />
      </div>
    );
  }
  return (
    <div
      className={clsx(styles.cover, large && styles.coverLarge)}
      data-variant={post.index % 4}
      aria-hidden
    >
      <span className={styles.coverCategory}>{post.category}</span>
      <span className={styles.coverMark}>
        Query<span>Flux</span>
      </span>
    </div>
  );
}

function Byline({ post }: { post: PostSummary }) {
  return (
    <p className={styles.byline}>
      {post.authorNames && (
        <>
          <span>{post.authorNames}</span>
          <span aria-hidden> · </span>
        </>
      )}
      <PostDate date={post.date} format="short" />
    </p>
  );
}

/** Wide card for the newest post. */
export function FeaturedPost({ post }: { post: PostSummary }) {
  return (
    <Link to={post.path} className={styles.featured}>
      <Cover post={post} large />
      <div className={styles.featuredBody}>
        <h2 className={styles.featuredTitle}>{post.title}</h2>
        <Byline post={post} />
        {post.description && <p className={styles.description}>{post.description}</p>}
        <span className={styles.chip}>{post.category}</span>
      </div>
    </Link>
  );
}

export function PostCard({ post }: { post: PostSummary }) {
  return (
    <Link to={post.path} className={styles.card}>
      <Cover post={post} />
      <div className={styles.cardBody}>
        <h3 className={styles.cardTitle}>{post.title}</h3>
        <Byline post={post} />
        {post.description && <p className={styles.description}>{post.description}</p>}
        <span className={styles.chip}>{post.category}</span>
      </div>
    </Link>
  );
}

import clsx from "clsx";
import Link from "@/components/link";
import type { Tag } from "@/lib/content/blog";
import styles from "./tag.module.css";

/** Link to a tag's posts; with a count it takes the shape of a label. */
export default function TagLink({ tag, count }: { tag: Tag; count?: number }) {
  return (
    <Link rel="tag" to={tag.path} className={clsx(styles.tag, count ? styles.label : styles.box)}>
      {tag.label}
      {count && <span>{count}</span>}
    </Link>
  );
}

/** "Tags:" and a post's tags on one line. */
export function InlineTags({ tags }: { tags: Tag[] }) {
  return (
    <>
      <b>Tags:</b>
      <ul className={clsx(styles.inlineList, "padding--none margin-left--sm")}>
        {tags.map((tag) => (
          <li key={tag.slug} className={styles.inlineItem}>
            <TagLink tag={tag} />
          </li>
        ))}
      </ul>
    </>
  );
}

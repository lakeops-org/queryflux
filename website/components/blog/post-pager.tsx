import Link from "@/components/link";
import type { Post } from "@/lib/content/blog";
import styles from "./post-pager.module.css";

/** Links to the next newer and older post. */
export default function PostPager({ newer, older }: { newer?: Post; older?: Post }) {
  return (
    <nav className={`pagination-nav ${styles.pager}`} aria-label="Blog post page navigation">
      {newer && (
        <Link className="pagination-nav__link pagination-nav__link--prev" to={newer.path}>
          <div className="pagination-nav__sublabel">Newer post</div>
          <div className="pagination-nav__label">{newer.title}</div>
        </Link>
      )}
      {older && (
        <Link className="pagination-nav__link pagination-nav__link--next" to={older.path}>
          <div className="pagination-nav__sublabel">Older post</div>
          <div className="pagination-nav__label">{older.title}</div>
        </Link>
      )}
    </nav>
  );
}

import Link from "@/components/link";
import type { Post } from "@/lib/content/blog";
import { EDIT_URL_BASE } from "@/lib/site";
import PostDate from "./post-date";
import { InlineTags } from "./tag";
import styles from "./post-footer.module.css";

function EditIcon() {
  return (
    <svg
      fill="currentColor"
      height="20"
      width="20"
      viewBox="0 0 40 40"
      className={styles.editIcon}
      aria-hidden="true"
    >
      <path d="m34.5 11.7l-3 3.1-6.3-6.3 3.1-3q0.5-0.5 1.2-0.5t1.1 0.5l3.9 3.9q0.5 0.4 0.5 1.1t-0.5 1.2z m-29.5 17.1l18.4-18.5 6.3 6.3-18.4 18.4h-6.3v-6.2z" />
    </svg>
  );
}

/** Tags, the edit link and the last update, below a post. */
export default function PostFooter({ post }: { post: Post }) {
  return (
    <footer className={styles.footer}>
      {post.tags.length > 0 && (
        <div className="row margin-top--sm blog-footer-edit-meta-row">
          <div className="col">
            <InlineTags tags={post.tags} />
          </div>
        </div>
      )}
      <div className="row margin-top--sm blog-footer-edit-meta-row">
        <div className={`col ${styles.edit}`}>
          <Link href={`${EDIT_URL_BASE}${post.sourcePath}`} className="edit-this-page">
            <EditIcon />
            Edit this page
          </Link>
        </div>
        <div className={`col ${styles.lastUpdated}`}>
          {post.lastUpdated && (
            <span className="last-updated">
              Last updated on{" "}
              <b>
                <PostDate date={post.lastUpdated} format="short" itemProp="dateModified" />
              </b>
            </span>
          )}
        </div>
      </div>
    </footer>
  );
}

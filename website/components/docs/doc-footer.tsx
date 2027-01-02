import clsx from "clsx";
import Link from "@/components/link";
import { EDIT_URL_BASE } from "@/lib/site";
import styles from "./doc-footer.module.css";

const dateFormat = new Intl.DateTimeFormat("en", {
  day: "numeric",
  month: "short",
  year: "numeric",
  timeZone: "UTC",
});

/** Link to the source file on GitHub and the date it last changed. */
export default function DocFooter({
  sourcePath,
  lastUpdated,
}: {
  sourcePath: string;
  lastUpdated?: Date;
}) {
  return (
    <footer className="doc-footer mt-lg">
      <div className="row margin-top--sm doc-footer-edit-meta-row">
        <div className={clsx("col", styles.edit)}>
          <Link href={EDIT_URL_BASE + sourcePath} className="edit-this-page">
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
            Edit this page
          </Link>
        </div>
        <div className={clsx("col", styles.lastUpdated)}>
          {lastUpdated && (
            <span className="last-updated">
              Last updated on{" "}
              <b>
                <time dateTime={lastUpdated.toISOString()} itemProp="dateModified">
                  {dateFormat.format(lastUpdated)}
                </time>
              </b>
            </span>
          )}
        </div>
      </div>
    </footer>
  );
}

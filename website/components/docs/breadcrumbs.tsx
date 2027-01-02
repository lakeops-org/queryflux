import clsx from "clsx";
import type { SidebarItem } from "./sidebar-items";
import JsonLd from "@/components/json-ld";
import Link from "@/components/link";
import { docBreadcrumbsJsonLd } from "@/lib/json-ld";
import styles from "./breadcrumbs.module.css";

/** Home, then the sidebar levels down to the current page. */
export default function Breadcrumbs({
  trail,
  docsHome,
}: {
  trail: SidebarItem[];
  /** Path of the first page of the docs version. */
  docsHome: string;
}) {
  return (
    <>
      <JsonLd data={docBreadcrumbsJsonLd(trail, docsHome)} />
      <nav
        className={clsx("doc-breadcrumbs", styles.breadcrumbsContainer)}
        aria-label="Breadcrumbs"
      >
        <ul className="breadcrumbs">
          <li className="breadcrumbs__item">
            <Link aria-label="Home page" className="breadcrumbs__link" href="/">
              <svg viewBox="0 0 24 24" className={styles.homeIcon} aria-hidden="true">
                <path
                  d="M10 19v-5h4v5c0 .55.45 1 1 1h3c.55 0 1-.45 1-1v-7h1.7c.46 0 .68-.57.33-.87L12.67 3.6c-.38-.34-.96-.34-1.34 0l-8.36 7.53c-.34.3-.13.87.33.87H5v7c0 .55.45 1 1 1h3c.55 0 1-.45 1-1z"
                  fill="currentColor"
                />
              </svg>
            </Link>
          </li>
          {trail.map(({ label, href }, i) => {
            const isCurrent = i === trail.length - 1;
            return (
              <li
                key={label}
                className={clsx("breadcrumbs__item", isCurrent && "breadcrumbs__item--active")}
              >
                {href && !isCurrent ? (
                  <Link className="breadcrumbs__link" href={href}>
                    <span>{label}</span>
                  </Link>
                ) : (
                  <span className="breadcrumbs__link">{label}</span>
                )}
              </li>
            );
          })}
        </ul>
      </nav>
    </>
  );
}

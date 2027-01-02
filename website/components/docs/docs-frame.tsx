"use client";

import clsx from "clsx";
import type { ReactNode } from "react";
import BackToTopButton from "./back-to-top-button";
import { useActiveSidebar } from "./docs-nav-provider";
import Sidebar from "./sidebar";
import styles from "./docs-frame.module.css";

/** Sidebar on the left (desktop widths only), the page on the right. */
export default function DocsFrame({ children }: { children: ReactNode }) {
  const sidebar = useActiveSidebar();
  return (
    <div className={styles.docsWrapper}>
      <BackToTopButton />
      <div className={styles.docRoot}>
        {sidebar && (
          <aside className={clsx("doc-sidebar-container", styles.docSidebarContainer)}>
            <div className={styles.sidebarViewport}>
              <div className={styles.sidebar}>
                <nav
                  key={sidebar.versionName}
                  aria-label="Docs sidebar"
                  className={clsx("menu thin-scrollbar", styles.menu)}
                >
                  <Sidebar items={sidebar.items} activePath={sidebar.activePath} />
                </nav>
              </div>
            </div>
          </aside>
        )}
        <main
          className={clsx(styles.docMainContainer, !sidebar && styles.docMainContainerNoSidebar)}
        >
          <div className="container padding-top--md padding-bottom--lg">{children}</div>
        </main>
      </div>
    </div>
  );
}

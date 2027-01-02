"use client";

import clsx from "clsx";
import { useState, type ReactNode } from "react";
import Collapsible from "@/components/navbar/collapsible";
import styles from "./toc.module.css";

export default function MobileTocToggle({ children }: { children: ReactNode }) {
  const [collapsed, setCollapsed] = useState(true);
  return (
    <div className={clsx("doc-toc-mobile", styles.tocMobile)}>
      <button
        type="button"
        aria-expanded={!collapsed}
        className={clsx(
          "clean-btn",
          styles.tocMobileButton,
          !collapsed && styles.tocMobileButtonExpanded
        )}
        onClick={() => setCollapsed(!collapsed)}
      >
        On this page
      </button>
      <Collapsible lazy className={styles.tocMobileContent} collapsed={collapsed}>
        {children}
      </Collapsible>
    </div>
  );
}

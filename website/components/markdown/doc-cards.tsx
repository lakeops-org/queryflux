import type { ReactNode } from "react";
import Link from "@/components/link";
import styles from "./doc-cards.module.css";

export type DocCardProps = {
  title: string;
  to: string;
  children: ReactNode;
};

/** Numbered link cards for doc landing pages: <DocCards><DocCard …/></DocCards>. */
export function DocCards({ children }: { children: ReactNode }) {
  return <div className={styles.grid}>{children}</div>;
}

export function DocCard({ title, to, children }: DocCardProps) {
  return (
    <Link to={to} className={styles.card}>
      <span className={styles.title}>
        {title}
        <span className={styles.arrow} aria-hidden>
          →
        </span>
      </span>
      <span className={styles.body}>{children}</span>
    </Link>
  );
}

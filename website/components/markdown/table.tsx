import type { ComponentProps } from "react";
import styles from "./table.module.css";

/** Table in a box of its own: on small screens a wide table scrolls there, not the page. */
export default function Table(props: ComponentProps<"table">) {
  return (
    // Focusable, so that a wide table can be scrolled with the keyboard.
    <div className={styles.box} tabIndex={0} role="group" aria-label="Table">
      <table className={styles.table} {...props} />
    </div>
  );
}

import Link from "@/components/link";
import { SITE_NAME } from "@/lib/site";
import styles from "./logo.module.css";

/** Text-only wordmark: "Query" + orange "Flux". */
export default function NavbarLogo() {
  return (
    <Link to="/" className={styles.brand} aria-label={`${SITE_NAME} home`}>
      <span className={styles.wordmark}>
        <span className={styles.query}>Query</span>
        <span className={styles.flux}>Flux</span>
      </span>
    </Link>
  );
}

import clsx from "clsx";
import Link from "@/components/link";
import type { Doc } from "@/lib/content/docs";

function PagerLink({ doc, direction }: { doc: Doc; direction: "prev" | "next" }) {
  return (
    <Link
      className={clsx("pagination-nav__link", `pagination-nav__link--${direction}`)}
      to={doc.path}
    >
      <div className="pagination-nav__sublabel">{direction === "prev" ? "Previous" : "Next"}</div>
      <div className="pagination-nav__label">{doc.sidebarLabel}</div>
    </Link>
  );
}

export default function DocPager({ previous, next }: { previous?: Doc; next?: Doc }) {
  return (
    <nav className="mt-lg pagination-nav" aria-label="Docs pages">
      {previous && <PagerLink doc={previous} direction="prev" />}
      {next && <PagerLink doc={next} direction="next" />}
    </nav>
  );
}

import clsx from "clsx";
import type { ReactNode } from "react";

/** Page column shared by posts and the tag and author pages, with an optional side column. */
export default function BlogLayout({
  children,
  aside,
  className,
}: {
  children: ReactNode;
  aside?: ReactNode;
  className?: string;
}) {
  return (
    <div className={clsx("blog-wrapper", className)}>
      <div className="container margin-vert--lg">
        <div className="row">
          <main className="col col--9 col--offset-1">{children}</main>
          {aside && <div className="col col--2">{aside}</div>}
        </div>
      </div>
    </div>
  );
}

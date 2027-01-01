import MobileTocToggle from "./mobile-toc-toggle";
import TocScrollSpy from "./toc-scroll-spy";
import type { TocItem } from "@/lib/markdown/types";

type TocNode = TocItem & { children: TocItem[] };

/** Puts every h3 under the h2 before it. */
function nest(toc: TocItem[]): TocNode[] {
  const roots: TocNode[] = [];
  for (const item of toc) {
    const parent = roots.at(-1);
    if (item.level === 3 && parent?.level === 2) parent.children.push(item);
    else roots.push({ ...item, children: [] });
  }
  return roots;
}

function TocLink({ item }: { item: TocItem }) {
  return (
    <a
      href={`#${item.id}`}
      className="table-of-contents__link"
      dangerouslySetInnerHTML={{ __html: item.html }}
    />
  );
}

function TocList({ toc }: { toc: TocItem[] }) {
  return (
    <ul className="table-of-contents table-of-contents__left-border">
      {nest(toc).map(({ children, ...item }) => (
        <li key={item.id}>
          <TocLink item={item} />
          {children.length > 0 && (
            <ul>
              {children.map((child) => (
                <li key={child.id}>
                  <TocLink item={child} />
                </li>
              ))}
            </ul>
          )}
        </li>
      ))}
    </ul>
  );
}

/** Sticky list beside the page that marks the section being read. */
export function DesktopToc({ toc, className }: { toc: TocItem[]; className?: string }) {
  return (
    <TocScrollSpy className={className}>
      <TocList toc={toc} />
    </TocScrollSpy>
  );
}

/** "On this page" button above the content that opens the list. */
export function MobileToc({ toc }: { toc: TocItem[] }) {
  return (
    <MobileTocToggle>
      <TocList toc={toc} />
    </MobileTocToggle>
  );
}

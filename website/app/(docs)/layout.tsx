import type { ReactNode } from "react";
import DocsFrame from "@/components/docs/docs-frame";
import DocsNavProvider from "@/components/docs/docs-nav-provider";
import SiteShell from "@/components/layout/site-shell";
import { getDocsNav } from "@/lib/content/docs-nav";

/** Stays mounted between docs pages, so the sidebar keeps its scroll position and open categories. */
export default function DocsLayout({ children }: { children: ReactNode }) {
  return (
    <DocsNavProvider versions={getDocsNav()}>
      <SiteShell>
        <DocsFrame>{children}</DocsFrame>
      </SiteShell>
    </DocsNavProvider>
  );
}

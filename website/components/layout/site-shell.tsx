import type { ReactNode } from "react";
import Footer from "./footer";
import SkipToContent, { SKIP_TO_CONTENT_ID } from "./skip-to-content";
import Navbar from "@/components/navbar/navbar";
import { DocsVersionsProvider } from "@/components/navbar/docs-nav-context";
import { getDocsVersions } from "@/lib/docs-versions";

/**
 * Page frame shared by every page: skip link, navbar, content, footer.
 */
export default function SiteShell({ children }: { children: ReactNode }) {
  return (
    <DocsVersionsProvider versions={getDocsVersions()}>
      <div id="site-root">
        <SkipToContent />
        <Navbar />
        <div id={SKIP_TO_CONTENT_ID} className="layout-main main-wrapper main-wrapper-flex">
          {children}
        </div>
        <Footer />
      </div>
    </DocsVersionsProvider>
  );
}

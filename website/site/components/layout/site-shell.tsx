import type { ReactNode } from "react";
import Footer from "./footer";
import SkipToContent, { SKIP_TO_CONTENT_ID } from "./skip-to-content";
import Navbar from "@/components/navbar/navbar";
import { DocsNavProvider, type ActiveDoc } from "@/components/navbar/docs-nav-context";
import { getDocsVersions } from "@/lib/docs-versions";

/**
 * Page frame shared by every page: skip link, navbar, content, footer. Same
 * structure and class names as the Docusaurus layout, so the site CSS applies
 * unchanged.
 */
export default function SiteShell({
  children,
  activeDoc,
}: {
  children: ReactNode;
  activeDoc?: ActiveDoc;
}) {
  return (
    <DocsNavProvider value={{ versions: getDocsVersions(), activeDoc }}>
      <div id="__docusaurus">
        <SkipToContent />
        <Navbar />
        <div id={SKIP_TO_CONTENT_ID} className="theme-layout-main main-wrapper main-wrapper-flex">
          {children}
        </div>
        <Footer />
      </div>
    </DocsNavProvider>
  );
}

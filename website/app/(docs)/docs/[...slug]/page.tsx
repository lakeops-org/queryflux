import type { Metadata } from "next";
import { notFound } from "next/navigation";
import Breadcrumbs from "@/components/docs/breadcrumbs";
import DocFooter from "@/components/docs/doc-footer";
import DocPager from "@/components/docs/doc-pager";
import { trailTo } from "@/components/docs/sidebar-items";
import { DesktopToc, MobileToc } from "@/components/toc/table-of-contents";
import UnlistedBanner from "@/components/docs/unlisted-banner";
import VersionBanner from "@/components/docs/version-banner";
import JsonLd from "@/components/json-ld";
import styles from "@/components/docs/doc-page.module.css";
import { getAllDocs, getDocs, type Doc } from "@/lib/content/docs";
import { getAdjacentDocs, getSidebar } from "@/lib/content/docs-nav";
import { getLatestVersion } from "@/lib/docs-versions";
import { docJsonLd } from "@/lib/json-ld";
import { renderMarkdown } from "@/lib/markdown/render";
import { pageMetadata } from "@/lib/seo";

type Props = { params: Promise<{ slug: string[] }> };

export const dynamicParams = false;

export function generateStaticParams() {
  return getAllDocs().map((doc) => ({ slug: doc.path.split("/").slice(2) }));
}

async function findDoc({ params }: Props): Promise<Doc> {
  const path = `/docs/${(await params).slug.join("/")}`;
  return getAllDocs().find((doc) => doc.path === path) ?? notFound();
}

/**
 * Search engines get the latest release's docs only. Other versions keep their own canonical
 * URL: they differ from the latest, and a canonical to another page would contradict noindex.
 */
const isIndexed = (doc: Doc) => doc.version.isLatest && !doc.unlisted;

export async function generateMetadata(props: Props): Promise<Metadata> {
  const doc = await findDoc(props);
  return pageMetadata({
    title: doc.title,
    description: doc.description,
    pathname: doc.path,
    keywords: doc.keywords?.join(","),
    noindex: !isIndexed(doc),
    markdown: isIndexed(doc),
  });
}

export default async function DocPage(props: Props) {
  const doc = await findDoc(props);
  const { version } = doc;
  const { content, toc, heading } = await renderMarkdown(doc.body, {
    sourcePath: doc.sourcePath,
    docsBasePath: version.basePath,
  });
  const trail = trailTo(getSidebar(version), doc.path);
  const latest = getLatestVersion();

  return (
    <div className="row">
      {isIndexed(doc) && <JsonLd data={docJsonLd(doc)} />}
      <div className={`col ${styles.docItemCol}`}>
        {doc.unlisted && <UnlistedBanner />}
        {!version.isLatest && (
          <VersionBanner
            version={version}
            latest={latest}
            latestPath={getDocs(latest).get(doc.id)?.path ?? latest.mainDocPath}
          />
        )}
        <div className={styles.docItemContainer}>
          <article>
            {trail.length > 0 && <Breadcrumbs trail={trail} docsHome={version.mainDocPath} />}
            <span className="doc-version-badge badge badge--secondary">
              Version: {version.label}
            </span>
            {toc.length > 0 && <MobileToc toc={toc} />}
            <div className="doc-markdown markdown">
              {!heading && (
                <header>
                  <h1>{doc.title}</h1>
                </header>
              )}
              {content}
            </div>
            <DocFooter sourcePath={doc.sourcePath} lastUpdated={doc.lastUpdated} />
          </article>
          <DocPager {...getAdjacentDocs(doc)} />
        </div>
      </div>
      {toc.length > 0 && (
        <div className="col col--3">
          <DesktopToc toc={toc} className="doc-toc-desktop" />
        </div>
      )}
    </div>
  );
}

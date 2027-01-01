"use client";

import Link from "@/components/link";
import { savePreferredVersion } from "@/components/navbar/docs-nav-context";
import type { DocsVersion } from "@/lib/docs-versions";
import { SITE_NAME } from "@/lib/site";

/** Tells readers of unreleased or old docs where the latest release's docs are. */
export default function VersionBanner({
  version,
  latest,
  latestPath,
}: {
  version: DocsVersion;
  latest: DocsVersion;
  /** The same doc in the latest release, or that release's first page. */
  latestPath: string;
}) {
  const label = <b>{version.label}</b>;
  return (
    <div className="doc-version-banner alert alert--warning margin-bottom--md" role="alert">
      <div>
        {version.name === "current" ? (
          <>
            This is unreleased documentation for {SITE_NAME} {label} version.
          </>
        ) : (
          <>
            This is documentation for {SITE_NAME} {label}, which is no longer actively maintained.
          </>
        )}
      </div>
      <div className="margin-top--md">
        For up-to-date documentation, see the{" "}
        <b>
          <Link href={latestPath} onClick={() => savePreferredVersion(latest.name)}>
            latest version
          </Link>
        </b>{" "}
        ({latest.label}).
      </div>
    </div>
  );
}

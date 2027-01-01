import { readJson } from "./content/files";

export type DocsVersion = {
  /** "current" for the unreleased docs, else the release ("0.4.0"). */
  name: string;
  /** Label in the version dropdown. */
  label: string;
  /** URL prefix: "/docs" (latest release), "/docs/next" or "/docs/0.3.0". */
  basePath: string;
  /** Path of the version's main doc (its first page). */
  mainDocPath: string;
  isLatest: boolean;
};

/**
 * Docs versions, newest first: the unreleased docs at /docs/next, the latest release at
 * /docs, older releases at /docs/<version>.
 */
export function getDocsVersions(): DocsVersion[] {
  const released = readJson<string[]>("versions.json");
  const [latest] = released;
  const versions: DocsVersion[] = [
    {
      name: "current",
      label: "Next",
      basePath: "/docs/next",
      mainDocPath: "/docs/next/intro",
      isLatest: false,
    },
  ];
  for (const name of released) {
    const basePath = name === latest ? "/docs" : `/docs/${name}`;
    versions.push({
      name,
      label: name,
      basePath,
      mainDocPath: `${basePath}/intro`,
      isLatest: name === latest,
    });
  }
  return versions;
}

export function getLatestVersion(): DocsVersion {
  const latest = getDocsVersions().find((version) => version.isLatest);
  if (!latest) throw new Error("versions.json lists no release");
  return latest;
}

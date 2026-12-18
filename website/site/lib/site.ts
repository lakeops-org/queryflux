// Site-wide constants: the one place URLs, names and links are defined.

export const SITE_URL = "https://queryflux.dev";
export const SITE_NAME = "QueryFlux";
export const SITE_TAGLINE = "Universal SQL query proxy and router in Rust";

export const GITHUB_REPO_URL = "https://github.com/lakeops-org/queryflux";
export const GITHUB_TREE_URL = `${GITHUB_REPO_URL}/tree/main`;
export const GITHUB_ISSUES_URL = `${GITHUB_REPO_URL}/issues`;
export const GITHUB_DISCUSSIONS_URL = `${GITHUB_REPO_URL}/discussions`;
export const EDIT_URL_BASE = `${GITHUB_REPO_URL}/tree/main/website/`;
export const SLACK_INVITE_URL =
  "https://join.slack.com/t/query-flux/shared_invite/zt-3v7qedxj9-o8ElCLGK0UXT8xBU0_bD8w";
export const LAKEOPS_URL = "https://lakeops.dev";
export const TWITTER_HANDLE = "@lakeops";
export const TWITTER_URL = "https://twitter.com/lakeops";

export const FAVICON_PATH = "/img/queryflux-tab-icon.png";
export const DEFAULT_OG_IMAGE = {
  path: "/img/queryflux-hero-banner.png",
  type: "image/png",
  width: 1200,
  height: 799,
} as const;

/** Absolute URL on queryflux.dev for a site path. */
export function absoluteUrl(pathname: string): string {
  if (/^https?:\/\//.test(pathname)) return pathname;
  return `${SITE_URL}${pathname.startsWith("/") ? "" : "/"}${pathname}`;
}

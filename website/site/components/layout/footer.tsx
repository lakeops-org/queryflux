import clsx from "clsx";
import Link from "@/components/link";
import {
  GITHUB_DISCUSSIONS_URL,
  GITHUB_ISSUES_URL,
  GITHUB_REPO_URL,
  LAKEOPS_URL,
} from "@/lib/site";

type FooterItem = { label: string; to?: string; href?: string };
type FooterColumn = { title: string; items: FooterItem[] };

const COLUMNS: FooterColumn[] = [
  {
    title: "Documentation",
    items: [
      { label: "Overview", to: "/docs/intro" },
      { label: "Getting started", to: "/docs/getting-started" },
      { label: "Installation", to: "/docs/installation/overview" },
      { label: "Studio", to: "/docs/studio" },
      { label: "Configuration", to: "/docs/configuration" },
      { label: "Architecture", to: "/docs/architecture/overview" },
    ],
  },
  {
    title: "Project",
    items: [
      { label: "Blog", to: "/blog" },
      { label: "Community", to: "/community" },
      { label: "Development", to: "/docs/development" },
      { label: "Contribute", to: "/docs/contribute" },
      { label: "Roadmap", to: "/docs/roadmap" },
    ],
  },
  {
    title: "Repository",
    items: [
      { label: "GitHub", href: GITHUB_REPO_URL },
      { label: "Issues", href: GITHUB_ISSUES_URL },
      { label: "Discussions", href: GITHUB_DISCUSSIONS_URL },
    ],
  },
];

/** Links to the QueryFlux repository get the GitHub mark instead of the external-link icon. */
function isQueryFluxOnGithub(href: string): boolean {
  try {
    const u = new URL(href);
    if (u.hostname !== "github.com") return false;
    const base = "/lakeops-org/queryflux";
    const p = u.pathname.replace(/\/+$/, "") || "/";
    return p === base || p.startsWith(`${base}/`);
  } catch {
    return false;
  }
}

function GitHubMarkIcon() {
  return (
    <svg
      className="footer__link-icon"
      width="16"
      height="16"
      viewBox="0 0 98 96"
      xmlns="http://www.w3.org/2000/svg"
      aria-hidden="true"
    >
      <path
        fill="currentColor"
        fillRule="evenodd"
        clipRule="evenodd"
        d="M48.854 0C21.839 0 0 22 0 49.217c0 21.756 13.993 40.172 33.405 46.69 2.427.49 3.316-1.059 3.316-2.362 0-1.141-.08-5.052-.08-9.127-13.59 2.934-16.42-5.867-16.42-5.867-2.184-5.704-5.42-7.17-5.42-7.17-4.448-3.015.324-3.015.324-3.015 4.934.326 7.523 5.052 7.523 5.052 4.367 7.496 11.404 5.378 14.235 4.074.404-3.178 1.699-5.378 3.074-6.6-10.839-1.195-22.179-5.378-22.179-24.057 0-5.378 1.939-9.778 5.014-13.173-.503-1.196-2.184-6.02.478-12.518 0 0 4.075-1.302 13.406 4.994 4.002-1.079 8.29-1.619 12.548-1.619 4.259 0 8.546.54 12.548 1.619 9.318-6.296 13.393-4.994 13.393-4.994 2.662 6.498 1.003 11.322.478 12.518 3.08 3.395 5.014 7.795 5.014 13.173 0 18.795-11.354 22.848-22.194 24.043 1.741 1.508 3.302 4.407 3.302 8.927 0 6.434-.057 11.621-.057 13.173 0 1.304.869 2.852 3.316 2.367 19.394-6.518 33.382-24.934 33.382-46.69C97.708 22 75.788 0 48.854 0z"
      />
    </svg>
  );
}

function FooterLink({ item }: { item: FooterItem }) {
  // Every external footer link points at the QueryFlux repository, so none
  // needs the generic external-link icon.
  const githubBranded = Boolean(item.href && isQueryFluxOnGithub(item.href));
  return (
    <Link className="footer__link-item" {...(item.href ? { href: item.href } : { to: item.to })}>
      <span className="footer__link-inner">
        {githubBranded && <GitHubMarkIcon />}
        {item.label}
      </span>
    </Link>
  );
}

export default function Footer() {
  return (
    <footer className="theme-layout-footer footer footer--dark">
      <div className="container container-fluid">
        <div className="row footer__links">
          {COLUMNS.map((column) => (
            <div key={column.title} className="theme-layout-footer-column col footer__col">
              <div className="footer__title">{column.title}</div>
              <ul className="footer__items clean-list">
                {column.items.map((item) => (
                  <li key={item.href ?? item.to} className="footer__item">
                    <FooterLink item={item} />
                  </li>
                ))}
              </ul>
            </div>
          ))}
          <div className={clsx("theme-layout-footer-column col footer__col footer__col--lakeops")}>
            <a
              href={`${LAKEOPS_URL}/`}
              className="footer__lakeops-brand"
              aria-label="LakeOps — visit lakeops.dev"
              target="_blank"
              rel="noopener noreferrer"
            >
              <img
                className="footer__lakeops-logo"
                src="/img/lakeops-logo.png"
                alt="LakeOps"
                width={180}
                height={180}
                loading="lazy"
                decoding="async"
              />
            </a>
          </div>
        </div>
        <div className="footer__bottom text--center">
          <div className="footer__copyright">
            {`Copyright © ${new Date().getFullYear()} QueryFlux contributors. QueryFlux documentation — Apache-2.0.`}
          </div>
        </div>
      </div>
    </footer>
  );
}

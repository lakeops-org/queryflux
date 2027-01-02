import SiteShell from "@/components/layout/site-shell";
import { pageMetadata } from "@/lib/seo";
import NotFoundRedirect from "./not-found-redirect";

// Next.js adds its own robots "noindex" tag to this page, so ours is left out.
const { robots: _robots, ...notFoundMetadata } = pageMetadata({
  title: "Page Not Found",
  pathname: "/404.html",
  noindex: true,
});
export const metadata = notFoundMetadata;

/** The router can't start on a URL like //docs/intro, so this runs before it. */
const SINGLE_LEADING_SLASH = `if (location.pathname.startsWith("//")) location.replace(location.pathname.replace(/^\\/+/, "/") + location.search + location.hash);`;

/** The 404 page (exported as 404.html), which GitHub Pages serves for every unknown URL. */
export default function NotFound() {
  return (
    <SiteShell>
      <script dangerouslySetInnerHTML={{ __html: SINGLE_LEADING_SLASH }} />
      <NotFoundRedirect />
      <main className="container margin-vert--xl">
        <div className="row">
          <div className="col col--6 col--offset-3">
            <h1 className="hero__title">Page Not Found</h1>
            <p>We could not find what you were looking for.</p>
            <p>
              Please contact the owner of the site that linked you to the original URL and let them
              know their link is broken.
            </p>
          </div>
        </div>
      </main>
    </SiteShell>
  );
}

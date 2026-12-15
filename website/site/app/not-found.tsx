import SiteShell from "@/components/layout/site-shell";
import { pageMetadata } from "@/lib/seo";

// The Docusaurus 404 page's tags, except that it is noindex. Next.js adds its own
// robots "noindex" tag to this page, so ours is left out rather than repeated.
const { robots: _robots, ...notFoundMetadata } = pageMetadata({
  title: "Page Not Found",
  pathname: "/404.html",
  noindex: true,
});
export const metadata = notFoundMetadata;

/** The 404 page (exported as 404.html), same content as the Docusaurus theme's. */
export default function NotFound() {
  return (
    <SiteShell>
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

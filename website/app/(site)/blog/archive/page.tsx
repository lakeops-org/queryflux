import { formatDate } from "@/components/blog/post-date";
import Heading from "@/components/heading";
import Link from "@/components/link";
import { getPosts, type Post } from "@/lib/content/blog";
import { pageMetadata } from "@/lib/seo";

export const metadata = pageMetadata({
  title: "Archive",
  description: "Archive",
  pathname: "/blog/archive",
  noindex: true,
});

/** Newest year first; posts within a year oldest first. */
function groupByYear(posts: Post[]): [string, Post[]][] {
  const years = new Map<string, Post[]>();
  for (const post of posts) {
    const year = String(post.date.getUTCFullYear());
    years.set(year, [post, ...(years.get(year) ?? [])]);
  }
  return [...years];
}

export default function ArchivePage() {
  return (
    <>
      <header className="hero hero--primary">
        <div className="container">
          <h1 className="hero__title">Archive</h1>
          <p className="hero__subtitle">Archive</p>
        </div>
      </header>
      <main>
        <section className="margin-vert--lg">
          <div className="container">
            <div className="row">
              {groupByYear(getPosts()).map(([year, posts]) => (
                <div key={year} className="col col--4 margin-vert--lg">
                  <Heading as="h3" id={year}>
                    {year}
                  </Heading>
                  <ul>
                    {posts.map((post) => (
                      <li key={post.slug}>
                        <Link to={post.path}>
                          {formatDate(post.date, "day")} - {post.title}
                        </Link>
                      </li>
                    ))}
                  </ul>
                </div>
              ))}
            </div>
          </div>
        </section>
      </main>
    </>
  );
}

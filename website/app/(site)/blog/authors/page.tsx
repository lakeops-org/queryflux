import AuthorCard from "@/components/blog/author";
import BlogLayout from "@/components/blog/blog-layout";
import { getAuthors } from "@/lib/content/blog";
import { pageMetadata } from "@/lib/seo";
import styles from "./authors.module.css";

export const metadata = pageMetadata({
  title: "Authors",
  pathname: "/blog/authors",
  noindex: true,
});

export default function AuthorsPage() {
  return (
    <BlogLayout>
      <h1>Authors</h1>
      <section className="margin-vert--lg">
        <ul>
          {getAuthors().map(({ author, postCount }) => (
            <li key={author.key} className={styles.author}>
              <AuthorCard author={author} postCount={postCount} />
            </li>
          ))}
        </ul>
      </section>
    </BlogLayout>
  );
}

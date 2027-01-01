import BlogLayout from "@/components/blog/blog-layout";
import TagLink from "@/components/blog/tag";
import Heading from "@/components/heading";
import { getTags } from "@/lib/content/blog";
import { pageMetadata } from "@/lib/seo";
import styles from "./tags.module.css";

export const metadata = pageMetadata({ title: "Tags", pathname: "/blog/tags", noindex: true });

type TagEntry = ReturnType<typeof getTags>[number];

function groupByLetter(entries: TagEntry[]): [string, TagEntry[]][] {
  const groups = new Map<string, TagEntry[]>();
  for (const entry of entries) {
    const letter = entry.tag.label[0].toUpperCase();
    groups.set(letter, [...(groups.get(letter) ?? []), entry]);
  }
  return [...groups];
}

export default function TagsPage() {
  return (
    <BlogLayout>
      <h1>Tags</h1>
      <section className="margin-vert--lg">
        {groupByLetter(getTags()).map(([letter, entries]) => (
          <article key={letter}>
            <Heading as="h2" id={letter}>
              {letter}
            </Heading>
            <ul className="padding--none">
              {entries.map(({ tag, posts }) => (
                <li key={tag.slug} className={styles.tag}>
                  <TagLink tag={tag} count={posts.length} />
                </li>
              ))}
            </ul>
            <hr />
          </article>
        ))}
      </section>
    </BlogLayout>
  );
}

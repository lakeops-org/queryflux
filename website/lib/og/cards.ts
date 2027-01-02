import { trailTo } from "@/components/docs/sidebar-items";
import { BLOG_TITLE, getPosts, type Post } from "@/lib/content/blog";
import { COVER_IMAGE } from "@/lib/cover-images";
import { getAllDocs, getDocs, type Doc } from "@/lib/content/docs";
import { getSidebar } from "@/lib/content/docs-nav";
import { getLatestVersion } from "@/lib/docs-versions";
import { SITE_NAME } from "@/lib/site";

export const CARD_SIZE = { width: 1200, height: 630 } as const;

/** What a generated social card shows. */
export type Card = {
  /** URL path of the image; the extension sets the content type it is served with. */
  path: string;
  /** Small line above the title: the site section the page belongs to. */
  label: string;
  title: string;
  /** Names the engines at the end of the lines. */
  showEngines?: boolean;
};

export type SocialImage = {
  path: string;
  type: string;
  width: number;
  height: number;
  alt: string;
};

const HOME_CARD: Card = {
  path: "/og/home.png",
  label: "Open-source SQL proxy",
  title: "One SQL endpoint for every engine and agent",
  showEngines: true,
};
const COMMUNITY_CARD: Card = {
  path: "/og/community.png",
  label: "Slack and GitHub",
  title: `${SITE_NAME} community`,
};
const BLOG_CARD: Card = {
  path: "/og/blog.png",
  label: "SQL for tools and AI agents",
  title: BLOG_TITLE,
};
/** For docs pages that the latest release doesn't have. */
const DOCS_CARD: Card = {
  path: "/og/docs.png",
  label: "Docs",
  title: `${SITE_NAME} documentation`,
};

/**
 * Posts whose cover tells the story on its own, even at thumbnail size. The other covers are
 * too detailed or too abstract for that, so those posts get a card with their title.
 */
const POSTS_SHARING_THEIR_COVER = new Set([
  "agents-sql-not-keys",
  "busiest-sql-user-has-amnesia",
  "your-llm-speaks-postgres",
]);

function docCard(doc: Doc): Card {
  const [section] = trailTo(getSidebar(doc.version), doc.path);
  const inSection = section?.type === "category" && section.href !== doc.path;
  return {
    path: `/og/docs/${doc.id}.png`,
    label: inSection ? `Docs / ${section.label}` : "Docs",
    title: doc.title,
  };
}

function postCard(post: Post): Card {
  return { path: `/og/blog/${post.slug}.png`, label: "Blog", title: post.title };
}

function sharesCover(post: Post): post is Post & { image: string } {
  return post.image !== undefined && POSTS_SHARING_THEIR_COVER.has(post.slug);
}

/** Every card the build draws. */
export function getCards(): Card[] {
  return [
    HOME_CARD,
    COMMUNITY_CARD,
    BLOG_CARD,
    DOCS_CARD,
    ...[...getDocs(getLatestVersion()).values()].map(docCard),
    ...getPosts()
      .filter((post) => !sharesCover(post))
      .map(postCard),
  ];
}

/** The card for a page. Every version of a doc shares the card of the latest release's page. */
function cardFor(pathname: string): Card {
  if (pathname === "/community") return COMMUNITY_CARD;
  if (pathname.startsWith("/docs/")) {
    const id = getAllDocs().find((doc) => doc.path === pathname)?.id;
    const doc = id && getDocs(getLatestVersion()).get(id);
    return doc ? docCard(doc) : DOCS_CARD;
  }
  if (pathname === "/blog" || pathname.startsWith("/blog/")) {
    const post = getPosts().find(({ path }) => path === pathname);
    return post ? postCard(post) : BLOG_CARD;
  }
  return HOME_CARD;
}

/** The image that represents a page when its link is shared. */
export function socialImage(pathname: string): SocialImage {
  const post = getPosts().find(({ path }) => path === pathname);
  if (post && sharesCover(post)) {
    return { path: post.image, ...COVER_IMAGE, alt: `Cover image of the post "${post.title}"` };
  }
  const { path, label, title } = cardFor(pathname);
  return {
    path,
    type: "image/png",
    ...CARD_SIZE,
    alt: `${SITE_NAME} card titled "${title}" (${label}), beside one line that fans out to several engines`,
  };
}

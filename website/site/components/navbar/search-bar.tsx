"use client";

import { autocomplete, type AutocompleteApi } from "@algolia/autocomplete-js";
import { useRouter } from "next/navigation";
import { createElement, Fragment, useEffect, useRef } from "react";
import { createRoot, type Root } from "react-dom/client";
import { isNextRoute } from "@/lib/routes";
import { useDisplayedVersion } from "./docs-nav-context";
import { HIGHLIGHT_STORAGE_KEY } from "./search-highlight";

// Same UI, options and strings as @cmfcmf/docusaurus-search-local (MIT), which
// the Docusaurus site used: Algolia's autocomplete in a detached modal, one
// result per page section. Results now come from a Pagefind index built from
// the exported site (scripts/search-index.mjs) instead of lunr.

const MAX_RESULTS = 8;
const CANDIDATE_PAGES = 10;

type SearchItem = {
  url: string;
  sectionTitle: string;
  pageTitle: string;
  section: string;
  terms: string[];
};

type PagefindWeightedLocation = { balanced_score: number };
type PagefindSubResult = {
  title: string;
  url: string;
  weighted_locations?: PagefindWeightedLocation[];
};
type PagefindData = {
  url: string;
  meta: { title?: string };
  filters: Record<string, string[]>;
  sub_results: PagefindSubResult[];
};
type Pagefind = {
  options: (o: Record<string, unknown>) => Promise<void>;
  search: (
    q: string,
    o?: { filters?: unknown }
  ) => Promise<{ results: { data: () => Promise<PagefindData> }[] } | null>;
};

let pagefindPromise: Promise<Pagefind | null> | null = null;

function loadPagefind(): Promise<Pagefind | null> {
  if (!pagefindPromise) {
    const url = "/pagefind/pagefind.js";
    pagefindPromise = import(/* webpackIgnore: true */ /* turbopackIgnore: true */ url)
      .then(async (mod: Pagefind) => {
        await mod.options({ excerptLength: 0 });
        return mod;
      })
      .catch(() => null);
  }
  return pagefindPromise;
}

function cleanUrl(url: string): string {
  return url.replace(/\.html(?=$|#)/, "").replace(/\/index(?=$|#)/, "/");
}

function tokenize(input: string): string[] {
  return input
    .toLowerCase()
    .split(/[\s\-]+/)
    .filter(Boolean);
}

async function searchSite(query: string, versionName: string): Promise<SearchItem[]> {
  const pagefind = await loadPagefind();
  if (!pagefind || !query.trim()) return [];
  const search = await pagefind.search(query, {
    filters: {
      // Pages and blog posts, plus the docs of the displayed version. (A list
      // value would mean "all of", so each section is its own alternative.)
      any: [{ section: "page" }, { section: "blog" }, { section: "docs", version: versionName }],
    },
  });
  if (!search) return [];
  const terms = tokenize(query);
  // Like the old lunr index, rank sections rather than pages: a section scores
  // the sum of its matches' weights, which Pagefind raises for words in headings.
  // Candidates come from the best pages; ties keep Pagefind's page order.
  const pages = await Promise.all(
    search.results.slice(0, CANDIDATE_PAGES).map((result) => result.data())
  );
  const ranked: { item: SearchItem; score: number; order: number }[] = [];
  for (const data of pages) {
    const pageTitle = data.meta.title ?? "";
    const section = data.filters.section?.[0] ?? "page";
    const subs = data.sub_results.length
      ? data.sub_results
      : [{ title: pageTitle, url: data.url, weighted_locations: [] }];
    for (const sub of subs) {
      const score = (sub.weighted_locations ?? []).reduce((sum, l) => sum + l.balanced_score, 0);
      ranked.push({
        item: { url: cleanUrl(sub.url), sectionTitle: sub.title, pageTitle, section, terms },
        score,
        order: ranked.length,
      });
    }
  }
  return ranked
    .sort((a, b) => b.score - a.score || a.order - b.order)
    .slice(0, MAX_RESULTS)
    .map((r) => r.item);
}

function rememberHighlight(item: SearchItem) {
  try {
    window.sessionStorage.setItem(
      HIGHLIGHT_STORAGE_KEY,
      JSON.stringify({
        path: item.url.split("#")[0],
        terms: item.terms,
        isDocsOrBlog: item.section === "docs" || item.section === "blog",
      })
    );
  } catch {
    // Without storage the landing page simply isn't highlighted.
  }
}

export default function SearchBar() {
  const router = useRouter();
  const containerRef = useRef<HTMLDivElement>(null);
  const version = useDisplayedVersion();
  const versionRef = useRef(version.name);
  useEffect(() => {
    versionRef.current = version.name;
  }, [version.name]);

  // The autocomplete theme reads dark mode from <body data-theme>.
  useEffect(() => {
    const sync = () =>
      document.body.setAttribute(
        "data-theme",
        document.documentElement.getAttribute("data-theme") ?? ""
      );
    const observer = new MutationObserver(sync);
    observer.observe(document.documentElement, {
      attributes: true,
      attributeFilter: ["data-theme"],
    });
    sync();
    return () => observer.disconnect();
  }, []);

  useEffect(() => {
    if (!containerRef.current) return undefined;
    const roots = new WeakMap<HTMLElement, Root>();
    const navigate = (url: string) => {
      if (isNextRoute(url)) router.push(url);
      else window.location.assign(url);
    };
    const api: AutocompleteApi<SearchItem> = autocomplete<SearchItem>({
      container: containerRef.current,
      placeholder: "Search...",
      renderer: {
        createElement,
        Fragment,
        render: (component, container) => {
          let root = roots.get(container as HTMLElement);
          if (!root) {
            root = createRoot(container as HTMLElement);
            roots.set(container as HTMLElement, root);
          }
          root.render(component as React.ReactElement);
        },
      },
      navigator: {
        navigate({ item, itemUrl }) {
          rememberHighlight(item);
          navigate(itemUrl);
        },
      },
      // Always open the modal search.
      detachedMediaQuery: "",
      // Preselect the first result.
      defaultActiveItemId: 0,
      translations: {
        clearButtonTitle: "Clear",
        detachedCancelButtonText: "Cancel",
        submitButtonTitle: "Submit",
      },
      getSources({ query }) {
        return [
          {
            sourceId: "search-results",
            getItemUrl: ({ item }) => item.url,
            getItems: () => searchSite(query, versionRef.current),
            templates: {
              item({ item }) {
                return (
                  <a
                    href={item.url}
                    className="aa-ItemLink"
                    onClick={(e) => {
                      e.preventDefault();
                      rememberHighlight(item);
                      navigate(item.url);
                    }}
                  >
                    <div className="aa-ItemContent">
                      <div className="aa-ItemContentBody">
                        <div className="aa-ItemContentTitle">{item.sectionTitle}</div>
                        {item.pageTitle !== item.sectionTitle && (
                          <div className="aa-ItemContentDescription">{item.pageTitle}</div>
                        )}
                      </div>
                    </div>
                    <div className="aa-ItemActions">
                      <button
                        className="aa-ItemActionButton aa-DesktopOnly aa-ActiveOnly"
                        type="button"
                        title="Select"
                      >
                        <svg viewBox="0 0 24 24" width="20" height="20" fill="currentColor">
                          <path d="M18.984 6.984h2.016v6h-15.188l3.609 3.609-1.406 1.406-6-6 6-6 1.406 1.406-3.609 3.609h13.172v-4.031z" />
                        </svg>
                      </button>
                    </div>
                  </a>
                );
              },
              noResults() {
                return (
                  <div className="aa-ItemContent">
                    <div className="aa-ItemContentBody">No results found.</div>
                  </div>
                );
              },
            },
          },
        ];
      },
    });
    return () => api.destroy();
  }, [router]);

  return (
    <div className="dsla-search-wrapper">
      <div className="dsla-search-field" ref={containerRef} />
    </div>
  );
}

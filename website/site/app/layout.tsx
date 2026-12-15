import type { Metadata } from "next";
import type { ReactNode } from "react";
import { preconnect } from "react-dom";
import Analytics from "@/components/layout/analytics";
import RouteProgress from "@/components/layout/route-progress";
import SearchHighlight from "@/components/navbar/search-highlight";
import JsonLd from "@/components/json-ld";
import { FeedLinks } from "@/components/seo-tags";
import { SITE_JSON_LD } from "@/lib/json-ld";
import { SITE_METADATA_BASE } from "@/lib/seo";
import { FAVICON_PATH } from "@/lib/site";
import "@/styles/globals.css";

export const metadata: Metadata = {
  metadataBase: SITE_METADATA_BASE,
  icons: { icon: FAVICON_PATH },
};

const GA_ID = process.env.NEXT_PUBLIC_GA_MEASUREMENT_ID?.trim();

export default function RootLayout({ children }: { children: ReactNode }) {
  preconnect("https://github.com");
  if (GA_ID) {
    preconnect("https://www.google-analytics.com");
    preconnect("https://www.googletagmanager.com");
  }
  return (
    <html lang="en" dir="ltr" data-theme="dark" data-theme-choice="dark">
      <body data-theme="dark">
        <FeedLinks />
        {/* Icon sprite used by external-link icons. */}
        <svg style={{ display: "none" }}>
          <defs>
            <symbol id="theme-svg-external-link" viewBox="0 0 24 24">
              <path
                fill="currentColor"
                d="M21 13v10h-21v-19h12v2h-10v15h17v-8h2zm3-12h-10.988l4.035 4-6.977 7.07 2.828 2.828 6.977-7.07 4.125 4.172v-11z"
              />
            </symbol>
          </defs>
        </svg>
        {SITE_JSON_LD.map((data) => (
          <JsonLd key={data["@type"]} data={data} />
        ))}
        {children}
        <SearchHighlight />
        <RouteProgress />
        <Analytics />
      </body>
    </html>
  );
}

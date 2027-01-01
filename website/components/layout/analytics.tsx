"use client";

import { OpenPanel } from "@openpanel/web";
import { usePathname } from "next/navigation";
import Script from "next/script";
import { useEffect, useRef } from "react";

// Analytics. Both are off unless their public id is set at build time (GitHub Actions variables).
//  - OpenPanel: screen views, outgoing links and data attributes.
//  - Google Analytics 4: the gtag snippet with anonymized IPs, plus a
//    page_view for each client-side navigation.

const OPENPANEL_CLIENT_ID = process.env.NEXT_PUBLIC_OPENPANEL_CLIENT_ID?.trim() || undefined;
const GA_ID = process.env.NEXT_PUBLIC_GA_MEASUREMENT_ID?.trim() || undefined;

/** OpenPanel cloud only accepts browser events from allowed origins; these are the dev ones. */
const OPENPANEL_DEV_ORIGINS = ["http://localhost:3000", "http://127.0.0.1:3000"];

declare global {
  interface Window {
    dataLayer?: unknown[];
    gtag?: (...args: unknown[]) => void;
  }
}

function OpenPanelInit() {
  const started = useRef(false);
  useEffect(() => {
    if (!OPENPANEL_CLIENT_ID || started.current) return;
    started.current = true;
    const isLocalDev = OPENPANEL_DEV_ORIGINS.includes(window.location.origin);
    new OpenPanel({
      clientId: OPENPANEL_CLIENT_ID,
      trackScreenViews: true,
      trackOutgoingLinks: true,
      trackAttributes: true,
      debug: isLocalDev,
    });
    if (isLocalDev) {
      console.info(
        "[OpenPanel] Local dev: add %s to your project CORS allowlist in the OpenPanel dashboard (Settings). Browser tracking uses clientId only — not clientSecret.",
        window.location.origin
      );
    }
  }, []);
  return null;
}

/** The gtag snippet. Not an inline script: the Content-Security-Policy blocks those. */
function GoogleAnalyticsInit({ id }: { id: string }) {
  useEffect(() => {
    if (window.gtag) return;
    const dataLayer = (window.dataLayer ??= []);
    window.gtag = function gtag() {
      // gtag.js only reads "arguments" objects, not arrays.
      dataLayer.push(arguments);
    };
    window.gtag("js", new Date());
    window.gtag("config", id, { anonymize_ip: true });
  }, [id]);
  return null;
}

function GoogleAnalyticsPageViews() {
  const pathname = usePathname();
  const previous = useRef<string | null>(null);
  // Report a page view whenever the path, query or hash changes.
  useEffect(() => {
    let timer: number | undefined;
    const report = () => {
      const current = window.location.pathname + window.location.search + window.location.hash;
      if (previous.current !== null && previous.current !== current) {
        window.clearTimeout(timer);
        timer = window.setTimeout(() => {
          window.gtag?.("set", "page_path", current);
          window.gtag?.("event", "page_view");
        });
      }
      previous.current = current;
    };
    report();
    window.addEventListener("hashchange", report);
    return () => {
      window.removeEventListener("hashchange", report);
      window.clearTimeout(timer);
    };
  }, [pathname]);
  return null;
}

export default function Analytics() {
  return (
    <>
      <OpenPanelInit />
      {GA_ID && (
        <>
          <Script
            src={`https://www.googletagmanager.com/gtag/js?id=${GA_ID}`}
            strategy="afterInteractive"
          />
          <GoogleAnalyticsInit id={GA_ID} />
          <GoogleAnalyticsPageViews />
        </>
      )}
    </>
  );
}

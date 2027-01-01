import { absoluteUrl } from "@/lib/site";

export const dynamic = "force-static";

const VALID_DAYS = 180;

/** Where to report a vulnerability (RFC 9116). The nightly build keeps the expiry date ahead. */
export function GET() {
  const expires = new Date(Date.now() + VALID_DAYS * 24 * 60 * 60 * 1000);
  return new Response(`Contact: https://github.com/lakeops-org/queryflux/security/advisories/new
Expires: ${expires.toISOString()}
Preferred-Languages: en
Canonical: ${absoluteUrl("/.well-known/security.txt")}
`);
}

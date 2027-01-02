import { Admonition, AdmonitionContent, AdmonitionHeading } from "@/components/markdown/admonition";

export default function UnlistedBanner() {
  return (
    <div className="unlisted-banner">
      <Admonition type="caution">
        <AdmonitionHeading type="caution">Unlisted page</AdmonitionHeading>
        <AdmonitionContent>
          This page is unlisted. Search engines will not index it, and only users having a direct
          link can access it.
        </AdmonitionContent>
      </Admonition>
    </div>
  );
}

/*
 * When a URL with an #anchor is opened, the browser scrolls to the heading while the web fonts are
 * still loading. Their text has another height, which moves the heading; Firefox leaves it there.
 * This scrolls to it again when the fonts are ready, unless the visitor has done anything meanwhile.
 *
 * An inline script, because the visitor can scroll before React runs. It leaves Back, Forward and
 * reloads alone, where the browser restores the scroll position.
 */
const SCRIPT = `(() => {
  if (!location.hash) return;
  let target;
  let alignedAt;
  let height;
  let interacted = false;
  const onInteraction = () => {
    interacted = true;
  };
  const onScroll = () => {
    target ??= document.querySelector(":target");
    if (!target) return;
    const { scrollHeight } = document.documentElement;
    const offset = parseFloat(getComputedStyle(target).scrollMarginTop) || 0;
    if (Math.abs(target.getBoundingClientRect().top - offset) < 2) alignedAt = scrollY;
    // Scrollbars send no input events. If the height changed, the browser may be keeping its place.
    else if (scrollHeight === height && Math.abs(scrollY - alignedAt) > 10) interacted = true;
    height = scrollHeight;
  };
  const inputs = ["wheel", "touchstart", "pointerdown", "keydown"];
  const options = { capture: true, passive: true };
  inputs.forEach((type) => addEventListener(type, onInteraction, options));
  addEventListener("scroll", onScroll, options);
  addEventListener("load", async () => {
    await document.fonts.ready;
    inputs.forEach((type) => removeEventListener(type, onInteraction, options));
    removeEventListener("scroll", onScroll, options);
    // Only now, because Safari has no entry yet while the page loads.
    const [navigation] = performance.getEntriesByType("navigation");
    if (navigation?.type !== "navigate") return;
    if (alignedAt !== undefined && !interacted) target.scrollIntoView();
  });
})();`;

export default function AnchorAlignment() {
  return <script dangerouslySetInnerHTML={{ __html: SCRIPT }} />;
}

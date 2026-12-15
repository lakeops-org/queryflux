#!/usr/bin/env node
// Visual parity: renders every route of two static builds in real browsers and
// compares them two ways.
//
//   1. Pixels: full-page screenshots compared with pixelmatch.
//   2. Layout + computed style: every visible text run and image is matched by
//      its text (or src) and occurrence, then its box and the styles a reader
//      sees are compared. This catches 1px shifts and colour or font drift that
//      a pixel threshold could hide.
//
// Animations and transitions are frozen and reduced motion is requested in
// both builds, so screenshots are deterministic.
//
// Usage:
//   node scripts/parity/visual.mjs --base <dir> --cand <dir> --routes /,/community
//        [--routes-file routes.txt] [--widths 375,768,1280,1920]
//        [--browsers chromium,webkit,firefox] [--out .parity/visual]
//        [--max-diff 0.001] [--states states.json] [--concurrency 4]
//
// states.json: { "<route>": [{ "name": "drawer-open", "width": 375,
//   "steps": [{ "click": "button[aria-label='Toggle navigation bar']" }, { "hover": "sel" }, { "wait": 300 }] }] }
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { chromium, webkit, firefox, devices as DEVICES } from "playwright";
import pixelmatch from "pixelmatch";
import { PNG } from "pngjs";
import { startServer } from "./serve.mjs";

const args = process.argv.slice(2);
const opt = (name, def) => {
  const i = args.indexOf(name);
  return i === -1 ? def : args[i + 1];
};
const baseDir = opt("--base");
const candDir = opt("--cand");
if (!baseDir || !candDir) {
  console.error(
    "Usage: visual.mjs --base <dir> --cand <dir> --routes a,b [--widths ...] [--browsers ...]"
  );
  process.exit(2);
}
let routes = (opt("--routes", "") || "").split(",").filter(Boolean);
if (opt("--routes-file"))
  routes = routes.concat(
    readFileSync(opt("--routes-file"), "utf8")
      .split("\n")
      .map((s) => s.trim())
      .filter(Boolean)
  );
const widths = opt("--widths", "375,768,1280,1920").split(",").map(Number);
const browserNames = opt("--browsers", "chromium,webkit,firefox").split(",");
// --devices "iPhone 15 Pro,iPad Pro 11,Pixel 7": Playwright device profiles (their
// browser engine, viewport, pixel ratio, mobile user agent and touch input)
// instead of --widths/--browsers. States narrower than 997px run on devices
// narrower than 997px, where the mobile navbar shows.
const deviceNames = opt("--devices")
  ? opt("--devices")
      .split(",")
      .map((d) => d.trim())
  : [];
for (const d of deviceNames) {
  if (!DEVICES[d]) {
    console.error(`Unknown device "${d}". See playwright's devices list.`);
    process.exit(2);
  }
}
const outDir = opt("--out", ".parity/visual");
const maxDiff = Number(opt("--max-diff", "0.001"));
const concurrency = Number(opt("--concurrency", "4"));
const states = opt("--states") ? JSON.parse(readFileSync(opt("--states"), "utf8")) : {};
const HEIGHT = { 375: 812, 768: 1024, 1280: 800, 1920: 1080 };

const FREEZE_CSS = `
*, *::before, *::after {
  animation: none !important;
  transition: none !important;
  caret-color: transparent !important;
  scroll-behavior: auto !important;
}`;

// Styles a reader can see. Compared exactly for every matched element.
const STYLE_PROPS = [
  "color",
  "font-family",
  "font-size",
  "font-weight",
  "font-style",
  "line-height",
  "letter-spacing",
  "text-transform",
  "text-decoration-line",
  "text-align",
  "background-color",
  "background-image",
  "border-top-width",
  "border-top-color",
  "border-top-style",
  "border-bottom-width",
  "border-bottom-color",
  "border-left-width",
  "border-left-color",
  "border-right-width",
  "border-right-color",
  "border-top-left-radius",
  "border-bottom-right-radius",
  "box-shadow",
  "opacity",
  "padding-top",
  "padding-left",
  "padding-right",
  "padding-bottom",
  "white-space",
  "visibility",
  "cursor",
  "filter",
  "backdrop-filter",
];

/** Runs in the page: visible leaves (text runs, images, svgs, inputs) with box + style. */
function collectLayout(props) {
  const out = [];
  const seen = new Map();
  const visible = (el) => {
    const cs = getComputedStyle(el);
    if (cs.display === "none" || cs.visibility === "hidden") return false;
    const r = el.getBoundingClientRect();
    return r.width > 0 && r.height > 0;
  };
  const push = (el, key) => {
    const n = (seen.get(key) || 0) + 1;
    seen.set(key, n);
    const r = el.getBoundingClientRect();
    const cs = getComputedStyle(el);
    const style = {};
    for (const p of props) style[p] = cs.getPropertyValue(p);
    out.push({
      key: `${key}#${n}`,
      tag: el.tagName.toLowerCase(),
      box: [r.left + scrollX, r.top + scrollY, r.width, r.height].map(
        (v) => Math.round(v * 10) / 10
      ),
      style,
    });
  };
  const walker = document.createTreeWalker(document.body, NodeFilter.SHOW_ELEMENT);
  for (let el = walker.currentNode; el; el = walker.nextNode()) {
    if (!(el instanceof Element) || !visible(el)) continue;
    const tag = el.tagName.toLowerCase();
    if (tag === "img") push(el, `img:${el.getAttribute("src")}`);
    else if (tag === "svg")
      push(
        el,
        `svg:${el.closest("[aria-label]")?.getAttribute("aria-label") || el.parentElement?.textContent?.trim().slice(0, 40) || ""}`
      );
    else if (tag === "input" || tag === "textarea")
      push(el, `${tag}:${el.getAttribute("placeholder") || el.getAttribute("aria-label") || ""}`);
    else {
      const own = [...el.childNodes]
        .filter((n) => n.nodeType === 3)
        .map((n) => n.textContent)
        .join("")
        .replace(/\s+/g, " ")
        .trim();
      if (own) push(el, `text:${own.slice(0, 80)}`);
    }
  }
  return {
    items: out,
    docHeight: document.documentElement.scrollHeight,
    docWidth: document.documentElement.scrollWidth,
  };
}

async function preparePage(page, url, width) {
  if (width) await page.setViewportSize({ width, height: HEIGHT[width] || 900 });
  const resp = await page.goto(url, { waitUntil: "networkidle", timeout: 60000 });
  await page.addStyleTag({ content: FREEZE_CSS });
  // Load lazy images: scroll to the bottom and back.
  await page.evaluate(async () => {
    for (let y = 0; y < document.documentElement.scrollHeight; y += 600) {
      window.scrollTo(0, y);
      await new Promise((r) => setTimeout(r, 20));
    }
    window.scrollTo(0, 0);
  });
  await page.waitForLoadState("networkidle");
  await page.evaluate(() => document.fonts.ready);
  // Lazy images that never entered the viewport may not have loaded yet: force
  // every image to load now and wait until each one is decoded.
  await page.evaluate(() =>
    Promise.all(
      [...document.images].map((img) => {
        img.loading = "eager";
        return img.decode().catch(() => undefined);
      })
    )
  );
  await page.waitForTimeout(150);
  return resp?.status();
}

async function runSteps(page, steps = []) {
  for (const s of steps) {
    if (s.click) await page.click(s.click);
    if (s.hover) await page.hover(s.hover);
    if (s.focus) await page.focus(s.focus);
    if (s.press) await page.keyboard.press(s.press);
    if (s.fill) await page.fill(s.fill[0], s.fill[1]);
    if (s.scroll !== undefined) await page.evaluate((y) => window.scrollTo(0, y), s.scroll);
    await page.waitForTimeout(s.wait ?? 250);
  }
}

// Firefox cannot capture pages taller than 32767px, so tall pages are taken in
// segments (same segments in both builds; heights that differ fail anyway).
const SEGMENT = 16000;
async function capture(page, fullPage) {
  if (!fullPage) return [await page.screenshot()];
  const { width, height } = await page.evaluate(() => ({
    width: document.documentElement.clientWidth,
    height: document.documentElement.scrollHeight,
  }));
  if (height <= SEGMENT) return [await page.screenshot({ fullPage: true })];
  const shots = [];
  for (let y = 0; y < height; y += SEGMENT) {
    shots.push(
      await page.screenshot({
        fullPage: true,
        clip: { x: 0, y, width, height: Math.min(SEGMENT, height - y) },
      })
    );
  }
  return shots;
}

/** A console error without what differs between two servers of the same page: origin and asset hashes. */
function errorKey(message) {
  return message
    .split("\n")[0]
    .replace(/https?:\/\/(127\.0\.0\.1|localhost):\d+/g, "")
    .replace(/\.[0-9a-f]{8,}\.(js|css)/g, ".$1");
}

function comparePng(a, b, diffPath) {
  const A = PNG.sync.read(a);
  const B = PNG.sync.read(b);
  if (A.width !== B.width || A.height !== B.height) {
    return { ratio: 1, size: `${A.width}x${A.height} vs ${B.width}x${B.height}` };
  }
  const diff = new PNG({ width: A.width, height: A.height });
  const n = pixelmatch(A.data, B.data, diff.data, A.width, A.height, { threshold: 0.1 });
  const ratio = n / (A.width * A.height);
  if (n > 0) writeFileSync(diffPath, PNG.sync.write(diff));
  return { ratio, pixels: n };
}

// Two computed values that render the same. Minifiers serialize some values
// differently: one writes a gradient's default 0%/100% stops and another drops
// them, and colour conversions (rgba -> hsla or hex) can round a channel by 1/255.
const GRADIENT = /((?:repeating-)?(?:linear|radial|conic)-gradient)\(/g;
function dropDefaultStops(value) {
  let out = "";
  let i = 0;
  for (const m of value.matchAll(GRADIENT)) {
    const start = m.index + m[0].length;
    let depth = 1;
    let j = start;
    while (j < value.length && depth > 0) {
      if (value[j] === "(") depth++;
      else if (value[j] === ")") depth--;
      j++;
    }
    const args = [];
    let d = 0;
    let from = start;
    for (let k = start; k < j - 1; k++) {
      if (value[k] === "(") d++;
      else if (value[k] === ")") d--;
      else if (value[k] === "," && d === 0) {
        args.push(value.slice(from, k).trim());
        from = k + 1;
      }
    }
    args.push(value.slice(from, j - 1).trim());
    const stops = args.map((a) => a);
    const firstStop = stops.findIndex((a) =>
      /^(rgb|hsl|#|transparent|currentcolor|color\()/i.test(a)
    );
    if (firstStop >= 0) stops[firstStop] = stops[firstStop].replace(/ 0%$/, "");
    stops[stops.length - 1] = stops[stops.length - 1].replace(/ 100%$/, "");
    out += value.slice(i, m.index) + m[0] + stops.join(", ") + ")";
    i = j;
  }
  return out + value.slice(i);
}
const CHANNELS = /rgba?\(([^)]+)\)/g;
export function sameRendering(a, b) {
  if (a === b) return true;
  const na = dropDefaultStops(a);
  const nb = dropDefaultStops(b);
  if (na === nb) return true;
  const shape = (v) => v.replace(CHANNELS, "rgb()");
  if (shape(na) !== shape(nb)) return false;
  const ca = [...na.matchAll(CHANNELS)].map((m) => m[1].split(/[ ,/]+/).map(Number));
  const cb = [...nb.matchAll(CHANNELS)].map((m) => m[1].split(/[ ,/]+/).map(Number));
  return ca.every(
    (c, i) =>
      c.length === cb[i].length && c.every((v, k) => Math.abs(v - cb[i][k]) <= (k < 3 ? 1 : 0.005))
  );
}

function compareLayout(A, B) {
  const issues = [];
  const mapB = new Map(B.items.map((i) => [i.key, i]));
  const mapA = new Map(A.items.map((i) => [i.key, i]));
  for (const a of A.items) {
    const b = mapB.get(a.key);
    if (!b) {
      issues.push(`missing ${a.key}`);
      continue;
    }
    const moved = a.box.some((v, i) => Math.abs(v - b.box[i]) > 0.5);
    if (moved) issues.push(`box ${a.key}: ${a.box.join(",")} -> ${b.box.join(",")}`);
    for (const p of Object.keys(a.style)) {
      if (!sameRendering(a.style[p], b.style[p]))
        issues.push(`style ${a.key} ${p}: ${a.style[p]} -> ${b.style[p]}`);
    }
  }
  for (const b of B.items) if (!mapA.has(b.key)) issues.push(`extra ${b.key}`);
  if (A.docHeight !== B.docHeight) issues.push(`document height ${A.docHeight} -> ${B.docHeight}`);
  if (A.docWidth !== B.docWidth) issues.push(`document width ${A.docWidth} -> ${B.docWidth}`);
  return issues;
}

const engines = { chromium, webkit, firefox };
const baseServer = await startServer(baseDir);
const candServer = await startServer(candDir);
const baseUrl = `http://127.0.0.1:${baseServer.address().port}`;
const candUrl = `http://127.0.0.1:${candServer.address().port}`;
mkdirSync(outDir, { recursive: true });

const jobs = [];
if (deviceNames.length) {
  for (const device of deviceNames) {
    const { defaultBrowserType: b, viewport } = DEVICES[device];
    for (const route of routes) {
      jobs.push({ b, group: device, device, route, w: viewport.width, state: null });
      for (const st of states[route] || []) {
        // Drawer states need the mobile navbar (narrower than 997px).
        if (st.width < 997 && viewport.width < 997)
          jobs.push({ b, group: device, device, route, w: viewport.width, state: st });
      }
    }
  }
} else {
  for (const b of browserNames) {
    for (const route of routes) {
      for (const w of widths) jobs.push({ b, group: b, route, w, state: null });
      for (const st of states[route] || [])
        jobs.push({ b, group: b, route, w: st.width, state: st });
    }
  }
}

const results = [];
for (const group of [...new Set(jobs.map((j) => j.group))]) {
  const queue = jobs.filter((j) => j.group === group);
  const { b, device } = queue[0];
  const browser = await engines[b].launch();
  const contextOptions = device
    ? { ...DEVICES[device], reducedMotion: "reduce" }
    : { reducedMotion: "reduce", deviceScaleFactor: 1 };
  const worker = async () => {
    const ctxA = await browser.newContext(contextOptions);
    const ctxB = await browser.newContext(contextOptions);
    const pA = await ctxA.newPage();
    const pB = await ctxB.newPage();
    // Console errors fail a render only when the baseline page does not log the
    // same error (third-party noise such as GitHub's avatar cookie is on both).
    const consoleErrors = [];
    const baseErrors = [];
    pB.on("console", (m) => m.type() === "error" && consoleErrors.push(m.text()));
    pB.on("pageerror", (e) => consoleErrors.push(String(e)));
    pA.on("console", (m) => m.type() === "error" && baseErrors.push(m.text()));
    pA.on("pageerror", (e) => baseErrors.push(String(e)));
    while (queue.length) {
      const job = queue.shift();
      const who = job.device ? job.device.replace(/\W+/g, "") : `${b}-${job.w}`;
      const tag = `${who}-${job.route.replace(/\//g, "_") || "_"}${job.state ? `-${job.state.name}` : ""}`;
      const res = {
        browser: job.device || b,
        route: job.route,
        width: job.w,
        state: job.state?.name || null,
      };
      const started = Date.now();
      let timer;
      try {
        consoleErrors.length = 0;
        baseErrors.length = 0;
        await Promise.race([
          new Promise((_, reject) => {
            timer = setTimeout(() => reject(new Error("render timed out after 120s")), 120000);
          }),
          (async () => {
            const [sA, sB] = await Promise.all([
              preparePage(pA, baseUrl + job.route, job.device ? null : job.w),
              preparePage(pB, candUrl + job.route, job.device ? null : job.w),
            ]);
            res.status = [sA, sB];
            if (job.state)
              await Promise.all([runSteps(pA, job.state.steps), runSteps(pB, job.state.steps)]);
            const fullPage = !job.state;
            const [shotsA, shotsB] = await Promise.all([
              capture(pA, fullPage),
              capture(pB, fullPage),
            ]);
            const shotA = shotsA[0];
            const shotB = shotsB[0];
            const px =
              shotsA.length !== shotsB.length
                ? { ratio: 1, size: `${shotsA.length} vs ${shotsB.length} segments` }
                : shotsA
                    .map((a, i) =>
                      comparePng(a, shotsB[i], path.join(outDir, `${tag}.${i}.diff.png`))
                    )
                    .reduce(
                      (acc, r, i, all) =>
                        r.size
                          ? r
                          : acc.size
                            ? acc
                            : {
                                ratio: acc.ratio + r.ratio / all.length,
                                pixels: acc.pixels + r.pixels,
                              },
                      { ratio: 0, pixels: 0 }
                    );
            res.pixels = px;
            const [lA, lB] = await Promise.all([
              pA.evaluate(collectLayout, STYLE_PROPS),
              pB.evaluate(collectLayout, STYLE_PROPS),
            ]);
            res.layout = compareLayout(lA, lB);
            const baseKeys = baseErrors.map(errorKey);
            res.consoleErrors = consoleErrors.filter((e) => !baseKeys.includes(errorKey(e)));
            res.ok =
              sA === sB &&
              px.ratio <= maxDiff &&
              res.layout.length === 0 &&
              res.consoleErrors.length === 0;
            if (!res.ok) {
              writeFileSync(path.join(outDir, `${tag}.base.png`), shotA);
              writeFileSync(path.join(outDir, `${tag}.cand.png`), shotB);
            }
          })(),
        ]);
      } catch (e) {
        res.ok = false;
        res.error = String(e).slice(0, 400);
      } finally {
        clearTimeout(timer);
      }
      res.ms = Date.now() - started;
      results.push(res);
      if (process.env.PARITY_VERBOSE) console.log(`${res.ok ? "ok  " : "FAIL"} ${tag} ${res.ms}ms`);
      else process.stdout.write(res.ok ? "." : "F");
    }
    await ctxA.close();
    await ctxB.close();
  };
  await Promise.all(Array.from({ length: concurrency }, worker));
  await browser.close();
}
baseServer.close();
candServer.close();

writeFileSync(path.join(outDir, "report.json"), JSON.stringify(results, null, 1));
const failed = results.filter((r) => !r.ok);
console.log(
  `\n${results.length - failed.length}/${results.length} renders match (max pixel diff ${maxDiff * 100}%).`
);
for (const f of failed.slice(0, Number(opt("--show", "30")))) {
  console.log(
    `✗ ${f.browser} ${f.width}px ${f.route}${f.state ? ` [${f.state}]` : ""}: ${f.error || `status ${f.status} pixels ${(f.pixels.ratio * 100).toFixed(3)}%${f.pixels.size ? ` (${f.pixels.size})` : ""}, ${f.layout.length} layout issues${f.consoleErrors?.length ? `, console: ${f.consoleErrors[0]}` : ""}`}`
  );
  for (const l of (f.layout || []).slice(0, 6)) console.log(`     ${l}`);
}
if (failed.length) process.exitCode = 1;

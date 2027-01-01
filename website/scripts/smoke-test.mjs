#!/usr/bin/env node
// End-to-end test of the exported site, served as on GitHub Pages, in Chromium, WebKit and
// Firefox: pages load without errors, and navigation, history, search, the mobile menu and the
// 404 page work.
//
// Needs the browsers once: npx playwright install chromium webkit firefox
// Usage: node scripts/smoke-test.mjs [--dir out] [--browsers chromium,webkit,firefox]
import { readFileSync } from "node:fs";
import path from "node:path";
import { chromium, firefox, webkit } from "playwright";
import { SITE_DIR, exportDir, option } from "./lib/export.mjs";
import { startServer } from "./serve.mjs";

const [latest] = JSON.parse(readFileSync(path.join(SITE_DIR, "versions.json"), "utf8"));
const ENGINES = { chromium, webkit, firefox };
const server = await startServer(exportDir());
const origin = `http://127.0.0.1:${server.address().port}`;
let failures = 0;

function assert(condition, message) {
  if (!condition) throw new Error(message);
}

/** Waits until the page's h1 starts with a text. */
const waitForHeading = (page, text) =>
  page.waitForFunction((t) => document.querySelector("h1")?.textContent.startsWith(t), text);

/** Font, background and width of the h1: they change if a page's styles are missing. */
const headingLook = (page) =>
  page.$eval("h1", (h1) => {
    const { fontSize, backgroundImage } = getComputedStyle(h1);
    return `${fontSize} ${backgroundImage} ${h1.getBoundingClientRect().width}`;
  });

/** Waits until the heading of the URL's #anchor is right below the navbar, where links lead to. */
const waitForAnchor = (page) =>
  page.waitForFunction(() => {
    const heading = document.getElementById(location.hash.slice(1));
    const offset = parseFloat(getComputedStyle(heading).scrollMarginTop);
    return offset > 0 && Math.abs(heading.getBoundingClientRect().top - offset) < 2;
  });

/** Presses Back or Forward without waiting for a page to load: there may be none. */
const traverse = (page, delta) => page.evaluate((d) => void window.history.go(d), delta);

async function search(page, words) {
  await page.click(".aa-DetachedSearchButton");
  await page.fill(".aa-Input", words);
  await page.waitForSelector(".aa-Item");
}

const PAGES = [
  "/",
  "/community",
  "/docs/intro",
  "/docs/next/intro",
  "/blog",
  "/blog/why-queryflux",
];

// Each test gets a fresh page, 1280px wide unless `width` is set, and fails on any error the page logs.
const TESTS = [
  ...PAGES.map((path) => ({
    name: `${path} loads`,
    async run(page) {
      const response = await page.goto(origin + path);
      assert(response.status() === 200, `status ${response.status()}`);
      await page.waitForLoadState("networkidle");
      assert((await page.locator("h1").count()) === 1, "expected one h1");
    },
  })),
  {
    name: "the footer is stable when the year changes after the build",
    async run(page) {
      await page.clock.setFixedTime(new Date("2099-01-01T12:00:00Z"));
      await page.goto(origin + "/community");
      await page.waitForLoadState("networkidle");
    },
  },
  {
    name: "the progress bar shows for a slow page, and not for a link within the page or a sidebar category",
    async run(page) {
      await page.goto(`${origin}/docs/configuration`);
      await page.waitForLoadState("networkidle");
      await page.click(".table-of-contents a >> nth=1");
      await page.waitForTimeout(600);
      assert((await page.locator("#nprogress").count()) === 0, "it shows for an anchor");
      const category = page.locator(".menu__link--sublist-caret:visible", {
        hasText: "Architecture",
      });
      await category.first().click();
      await page.waitForTimeout(600);
      assert((await page.locator("#nprogress").count()) === 0, "it shows for a sidebar category");
      // From here on page data is slow, prefetched or not.
      await page.route("**/*.txt*", async (route) => {
        await new Promise((resolve) => setTimeout(resolve, 2500));
        await route.continue().catch(() => {});
      });
      await page.goto(`${origin}/community`);
      await page.click(".navbar__items a[href='/blog']");
      await page.waitForSelector("#nprogress", { state: "attached" });
      await waitForHeading(page, "The QueryFlux Blog");
      await page.waitForSelector("#nprogress", { state: "detached" });
    },
  },
  {
    name: "a search result on the current page highlights the words",
    async run(page) {
      await page.goto(`${origin}/community`);
      await search(page, "slack");
      await page.click(".aa-Item a[href^='/community']");
      await page.waitForSelector("main mark");
    },
  },
  {
    name: "the content security policy blocks injected scripts",
    async run(page) {
      await page.goto(`${origin}/docs/intro`);
      const blocked = await page.evaluate(async () => {
        const violations = [];
        document.addEventListener("securitypolicyviolation", (e) =>
          violations.push(e.effectiveDirective)
        );
        const inline = document.createElement("script");
        inline.textContent = "window.injected = true";
        const external = document.createElement("script");
        external.src = "https://example.com/x.js";
        document.body.append(inline, external);
        await fetch("https://example.com/").catch(() => {});
        await new Promise((resolve) => setTimeout(resolve, 200));
        return { ran: "injected" in window, violations: violations.length };
      });
      assert(!blocked.ran, "an inline script ran");
      assert(blocked.violations === 3, `${blocked.violations} of 3 blocked`);
    },
    expectedErrors: /Content.Security.Policy|Refused to|Fetch API cannot load/i,
  },
  {
    name: "an unknown URL shows the 404 page",
    async run(page) {
      const response = await page.goto(`${origin}/no-such-page`);
      assert(response.status() === 404, `status ${response.status()}`);
      await waitForHeading(page, "Page Not Found");
      await page.waitForLoadState("networkidle");
      assert(page.url() === `${origin}/no-such-page`, `moved to ${page.url()}`);
    },
  },
  ...[
    ["/community/", "/community"],
    ["/docs/intro/?q=sql#main", "/docs/intro?q=sql#main"],
    ["/Docs/0.3.0/Intro", "/docs/0.3.0/intro"],
    ["/blog/why-queryflux.html/", "/blog/why-queryflux"],
    ["/docs", "/docs/intro"],
    ["/docs/next/", "/docs/next/intro"],
    ["/docs/0.3.0", "/docs/0.3.0/intro"],
    [`/docs/${latest}`, "/docs/intro"],
    [`/docs/${latest}/studio?q=sql#main`, "/docs/studio?q=sql#main"],
    ["/docs/next/operations/site-agent", "/docs/next/operations/worker-mode"],
    ["/docs/architecture/access-control", "/docs/access-control/overview"],
    ["/docs/architecture/adding-engine-support/", "/docs/architecture/adding-engine-support"],
    ["//docs/intro?q=sql#main", "/docs/intro?q=sql#main"],
    ["/docs/intro%20", "/docs/intro"],
  ].map(([from, to]) => ({
    name: `${from} goes to ${to}`,
    async run(page) {
      await page.goto(origin + from);
      await page.waitForURL(origin + to);
      await page.waitForLoadState("networkidle");
    },
  })),
  {
    name: "a page opened as .html looks the same",
    async run(page) {
      const activeLinks = () =>
        page.$$eval(".navbar__link--active, .menu__link--active", (links) =>
          links.map((link) => link.getAttribute("href")).join(" ")
        );
      await page.goto(`${origin}/docs/studio`);
      await page.waitForLoadState("networkidle");
      const expected = await activeLinks();
      assert(expected.includes("/docs/studio"), `active links: ${expected}`);
      await page.goto(`${origin}/docs/studio.html`);
      await page.waitForLoadState("networkidle");
      const actual = await activeLinks();
      assert(actual === expected, `active links: ${actual} instead of ${expected}`);
    },
  },
  {
    name: "redirects work without JavaScript",
    javaScriptEnabled: false,
    async run(page) {
      await page.goto(`${origin}/docs/next`);
      await page.waitForURL(`${origin}/docs/next/intro`);
    },
  },
  {
    name: "links change pages without a reload and keep the styles",
    async run(page) {
      await page.goto(`${origin}/community`);
      const look = await headingLook(page);
      await page.goto(`${origin}/`);
      await page.waitForLoadState("networkidle");
      await page.evaluate(() => (window.sameDocument = true));
      await page.click(".navbar__items a[href='/community']");
      await page.waitForURL("**/community");
      await waitForHeading(page, "Community");
      assert(await page.evaluate(() => window.sameDocument === true), "the page reloaded");
      const lookAfter = await headingLook(page);
      assert(lookAfter === look, `styles differ: ${lookAfter} instead of ${look}`);
      await page.goBack();
      await page.waitForSelector("[aria-controls='hero-panel-clients']");
    },
  },
  {
    name: "the docs open from the navbar",
    async run(page) {
      await page.goto(`${origin}/`);
      await page.click(".navbar__items a[href='/docs/intro']");
      await page.waitForURL("**/docs/intro");
      await page.waitForSelector("article h1");
    },
  },
  {
    name: "search opens a page and highlights the words",
    async run(page) {
      await page.goto(`${origin}/`);
      await search(page, "slack");
      await page.click(".aa-Item a[href='/community']");
      await page.waitForURL("**/community");
      await page.waitForSelector("main mark");
    },
  },
  {
    name: "search opens the docs with the Enter key",
    async run(page) {
      await page.goto(`${origin}/`);
      await search(page, "kubernetes");
      await page.keyboard.press("Enter");
      await page.waitForURL("**/docs/**");
      await page.waitForSelector("article mark");
    },
  },
  {
    name: "the mobile menu opens, and closes after a click",
    width: 375,
    async run(page) {
      await page.goto(`${origin}/`);
      await page.waitForLoadState("networkidle");
      await page.click("button[aria-label='Toggle navigation bar']");
      await page.waitForSelector(".navbar-sidebar--show");
      await page.click(".navbar-sidebar a[href='/community']");
      await page.waitForURL("**/community");
      await page.waitForSelector(".navbar-sidebar--show", { state: "detached" });
    },
  },
  {
    name: "Back closes the mobile menu and stays on the page",
    width: 375,
    async run(page) {
      const toggle = (state) => page.click(`button[aria-label='${state} navigation bar']`);
      const waitForMenu = (state) => page.waitForSelector(".navbar-sidebar--show", { state });
      const closeByMoving = async (delta) => {
        const url = page.url();
        const heading = await page.textContent("h1");
        await toggle("Toggle");
        await waitForMenu("attached");
        await traverse(page, delta);
        await waitForMenu("detached");
        await page.waitForTimeout(500);
        assert(page.url() === url, `moved to ${page.url()}`);
        await waitForHeading(page, heading);
      };
      await page.goto(`${origin}/blog`);
      await page.waitForLoadState("networkidle");
      await page.click("main a[href='/blog/why-queryflux']");
      await waitForHeading(page, "Why QueryFlux");
      const entries = await page.evaluate(() => window.history.length);
      await closeByMoving(-1);
      await closeByMoving(-1);
      await toggle("Toggle");
      await waitForMenu("attached");
      await toggle("Close");
      await waitForMenu("detached");
      await traverse(page, -1);
      await waitForHeading(page, "The QueryFlux Blog");
      await closeByMoving(1);
      await traverse(page, 1);
      await waitForHeading(page, "Why QueryFlux");
      await closeByMoving(-1);
      const entriesAfter = await page.evaluate(() => window.history.length);
      assert(entriesAfter === entries, `${entriesAfter} history entries instead of ${entries}`);
    },
  },
  {
    name: "Back and Forward return to pages left at an #anchor",
    async run(page) {
      await page.goto(`${origin}/docs/studio`);
      await page.waitForLoadState("networkidle");
      await page.click(".table-of-contents a >> nth=2");
      await waitForAnchor(page);
      const studio = page.url();
      await page.click("aside a[href='/docs/authentication']");
      await waitForHeading(page, "Authentication");
      const title = await page.title();
      await page.click("main h2 .hash-link >> nth=1", { force: true });
      await waitForAnchor(page);
      const authentication = page.url();
      await page.click(".navbar__items a[href='/community']");
      await waitForHeading(page, "Community");

      await traverse(page, -1);
      await waitForHeading(page, "Authentication");
      await waitForAnchor(page);
      assert(page.url() === authentication, `Back leads to ${page.url()}`);
      assert((await page.title()) === title, `the title is ${await page.title()}`);
      await traverse(page, -2);
      await waitForHeading(page, "QueryFlux Studio");
      await waitForAnchor(page);
      assert(page.url() === studio, `Back leads to ${page.url()}`);
      await traverse(page, 3);
      await waitForHeading(page, "Community");
    },
  },
  {
    name: "an #anchor followed while another page loads belongs to the page shown",
    async run(page) {
      await page.route("**/*.txt*", async (route) => {
        await new Promise((resolve) => setTimeout(resolve, 2000));
        await route.continue().catch(() => {});
      });
      await page.goto(`${origin}/docs/studio`);
      await page.waitForSelector(".table-of-contents a");
      await page.click(".navbar__items a[href='/community']");
      await page.click(".table-of-contents a >> nth=2");
      await page.waitForTimeout(3000);
      const heading = await page.textContent("h1");
      const expected = page.url().includes("/docs/studio#") ? "QueryFlux Studio" : "Community";
      assert(heading.startsWith(expected), `${heading} is shown at ${page.url()}`);
    },
  },
  ...[false, true].map((scrolls) => ({
    name: scrolls
      ? "a visitor who scrolls while the fonts load isn't moved"
      : "a link to an #anchor stays at the heading when the fonts load",
    async run(page) {
      await page.route("**/*.woff2", async (route) => {
        await new Promise((resolve) => setTimeout(resolve, 1000));
        await route.continue().catch(() => {});
      });
      const url = `${origin}/docs/studio#health-and-reconcile-fields-adbc`;
      await page.goto(url, { waitUntil: "commit" });
      await page.waitForFunction(() => document.body && window.scrollY > 1000);
      if (scrolls) {
        // Safari goes to the heading a second time on its own, which can swallow an earlier scroll.
        await page.waitForTimeout(400);
        await page.mouse.move(640, 450);
        await page.mouse.wheel(0, -900);
      }
      await page.waitForLoadState("load");
      await page.evaluate(() => document.fonts.ready.then(() => {}));
      await page.waitForTimeout(300);
      if (!scrolls) return waitForAnchor(page);
      const top = await page.$eval(
        "#health-and-reconcile-fields-adbc",
        (heading) => heading.getBoundingClientRect().top
      );
      assert(top > 500, `the heading is at ${top}`);
    },
  })),
  {
    name: "Tab stops at the sidebar links of open categories",
    async run(page) {
      await page.goto(`${origin}/docs/getting-started`);
      await page.waitForLoadState("networkidle");
      const category = page.locator("aside li:has(> div > a[href='/docs/getting-started'])");
      const caret = category.locator("button");
      const link = category.locator("ul a").first();
      await caret.focus();
      await page.keyboard.press("Tab");
      assert(await link.evaluate((a) => a === document.activeElement), "the link is skipped");
      await caret.click();
      await link.waitFor({ state: "hidden" });
      await caret.focus();
      await page.keyboard.press("Tab");
      const inList = await category
        .locator("ul")
        .evaluate((ul) => ul.contains(document.activeElement));
      assert(!inList, "a link of a closed category has the focus");
    },
  },
  {
    name: "the skip link comes first and jumps to the content",
    async run(page, browser) {
      await page.goto(`${origin}/community`);
      await page.waitForLoadState("networkidle");
      const link = page.getByRole("link", { name: "Skip to main content" });
      // In WebKit, Tab skips links unless the user has turned that on.
      if (browser === "webkit") await link.focus();
      else await page.keyboard.press("Tab");
      assert(await link.evaluate((a) => a === document.activeElement), "not the first tab stop");
      await page.keyboard.press("Enter");
      // Firefox moves the focus without scrolling.
      if (browser === "firefox") return;
      await page.waitForFunction(
        () => Math.abs(document.querySelector("main").getBoundingClientRect().top) <= 1
      );
    },
  },
  {
    name: "the home page's tabs and questions respond",
    async run(page) {
      await page.goto(`${origin}/`);
      await page.waitForLoadState("networkidle");
      await page.click("[aria-controls='hero-panel-clients']");
      await page.waitForSelector("[aria-controls='hero-panel-clients'][aria-selected='true']");
      await page.click("details summary");
      await page.waitForSelector("details[open]");
    },
  },
];

/** Collects console errors, exceptions and failed requests. */
function recordErrors(page) {
  const errors = [];
  page.on("pageerror", (error) => errors.push(String(error)));
  page.on("console", (message) => {
    if (message.type() !== "error" || !message.location().url.startsWith(origin)) return;
    // Failed requests are recorded below, with their URL. Firefox calls an image truncated when a
    // redirect leaves the page while it loads.
    if (!/Failed to load resource|Image corrupt or truncated/.test(message.text())) {
      errors.push(message.text());
    }
  });
  page.on("response", (response) => {
    if (response.status() >= 400 && response.request().resourceType() !== "document") {
      errors.push(`${response.status()} ${response.url()}`);
    }
  });
  return errors;
}

for (const name of option("browsers", "chromium,webkit,firefox").split(",")) {
  console.log(`\n${name}`);
  const browser = await ENGINES[name].launch();
  for (const test of TESTS) {
    const context = await browser.newContext({
      viewport: { width: test.width ?? 1280, height: 900 },
      javaScriptEnabled: test.javaScriptEnabled ?? true,
    });
    const page = await context.newPage();
    page.setDefaultTimeout(15_000);
    const errors = recordErrors(page);
    try {
      await test.run(page, name);
      const unexpected = errors.filter((error) => !test.expectedErrors?.test(error));
      assert(unexpected.length === 0, `page errors: ${unexpected.join(" | ")}`);
      console.log(`  ✓ ${test.name}`);
    } catch (error) {
      failures++;
      console.log(`  ✗ ${test.name}: ${error.message.split("\n")[0]}`);
    }
    await context.close();
  }
  await browser.close();
}

server.close();
console.log(failures ? `\n✗ ${failures} test(s) failed` : "\n✓ all tests passed");
process.exit(failures ? 1 : 0);

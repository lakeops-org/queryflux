#!/usr/bin/env node
// Functional smoke test of the deployable site (the merged build by default),
// served like GitHub Pages, in Chromium, WebKit and Firefox.
//
// Usage: node scripts/e2e/smoke.mjs [--dir ../build] [--browsers chromium,webkit,firefox]
import path from "node:path";
import { fileURLToPath } from "node:url";
import { chromium, firefox, webkit } from "playwright";
import { startServer } from "../parity/serve.mjs";

const here = path.dirname(fileURLToPath(import.meta.url));
const args = process.argv.slice(2);
const opt = (n, d) => (args.includes(n) ? args[args.indexOf(n) + 1] : d);
const dir = path.resolve(here, "../..", opt("--dir", "../build"));
const browsers = opt("--browsers", "chromium,webkit,firefox").split(",");
const engines = { chromium, webkit, firefox };

const server = await startServer(dir, 0);
const origin = `http://127.0.0.1:${server.address().port}`;
let failures = 0;

async function check(name, fn) {
  try {
    await fn();
    console.log(`  ✓ ${name}`);
  } catch (err) {
    failures++;
    console.log(`  ✗ ${name}: ${err.message.split("\n")[0]}`);
  }
}
function assert(cond, message) {
  if (!cond) throw new Error(message);
}

for (const name of browsers) {
  console.log(`\n${name}`);
  const browser = await engines[name].launch();
  const newPage = async (width = 1280) => {
    const context = await browser.newContext({ viewport: { width, height: 900 } });
    const page = await context.newPage();
    page.errors = [];
    page.on("pageerror", (e) => page.errors.push(String(e)));
    page.on("console", (m) => {
      // A 404 document logs "Failed to load resource"; failed subresources are
      // caught by the response listener below instead.
      if (/Failed to load resource/.test(m.text())) return;
      if (m.type() === "error" || /hydrat/i.test(m.text())) page.errors.push(m.text());
    });
    page.on("response", (r) => {
      if (r.status() >= 400 && r.request().resourceType() !== "document") {
        page.errors.push(`${r.status()} ${r.url()}`);
      }
    });
    return page;
  };
  const noErrors = (page) =>
    assert(page.errors.length === 0, `console errors: ${page.errors.join(" | ")}`);

  for (const route of ["/", "/community"]) {
    await check(`${route} loads without errors`, async () => {
      const page = await newPage();
      const res = await page.goto(origin + route);
      assert(res.status() === 200, `status ${res.status()}`);
      await page.waitForTimeout(1000);
      assert(
        (await page.$$('link[rel=stylesheet][href^="/_next/static/css/site."]')).length === 1,
        "CSS bundle not linked"
      );
      noErrors(page);
      await page.context().close();
    });
  }

  await check("unknown URL shows the 404 page", async () => {
    const page = await newPage();
    const res = await page.goto(`${origin}/no-such-page`);
    assert(res.status() === 404, `status ${res.status()}`);
    await page.waitForTimeout(800);
    assert((await page.textContent("h1")) === "Page Not Found", "no 404 heading");
    noErrors(page);
    await page.context().close();
  });

  // GitHub Pages answers 404 for these, but 404.html renders the right page,
  // as on the live site (trailing slash; the router ignores it).
  for (const [url, heading] of [
    ["/community/", "Community"],
    ["/docs/intro/", "QueryFlux documentation"],
    ["/docs/0.3.0/intro/", "QueryFlux documentation"],
    ["/blog/why-queryflux/", "Why QueryFlux"],
    ["/docs/intro/no-such-page", "Page Not Found"],
  ]) {
    await check(`${url} shows "${heading}"`, async () => {
      const page = await newPage();
      await page.goto(origin + url);
      await page.waitForFunction(
        (h) => document.querySelector("h1")?.textContent?.startsWith(h),
        heading,
        { timeout: 15000 }
      );
      await page.context().close();
    });
  }

  await check("navbar link moves between Next pages without a reload, styles intact", async () => {
    const page = await newPage();
    await page.goto(origin + "/");
    await page.waitForTimeout(800);
    const direct = await (async () => {
      const p = await newPage();
      await p.goto(origin + "/community");
      await p.waitForTimeout(800);
      const s = await p.$eval("h1", (h) => {
        const cs = getComputedStyle(h);
        return [cs.fontSize, cs.backgroundImage, h.getBoundingClientRect().width].join("|");
      });
      await p.context().close();
      return s;
    })();
    await page.evaluate(() => (window.__noReload = true));
    await page.click(".navbar__items a.navbar__link[href='/community']");
    await page.waitForURL("**/community");
    await page.waitForTimeout(800);
    assert(await page.evaluate(() => window.__noReload === true), "full page reload");
    const viaNav = await page.$eval("h1", (h) => {
      const cs = getComputedStyle(h);
      return [cs.fontSize, cs.backgroundImage, h.getBoundingClientRect().width].join("|");
    });
    assert(viaNav === direct, `styles differ after client navigation: ${viaNav} vs ${direct}`);
    await page.goBack();
    await page.waitForURL(origin + "/");
    await page.waitForTimeout(500);
    assert(
      (await page.$$("[aria-controls='hero-panel-clients']")).length === 1,
      "home not restored"
    );
    noErrors(page);
    await page.context().close();
  });

  await check("Docs link opens the Docusaurus docs", async () => {
    const page = await newPage();
    await page.goto(origin + "/");
    await page.click(".navbar__items a.navbar__link[href='/docs/intro']");
    await page.waitForURL("**/docs/intro");
    await page.waitForSelector("article h1");
    await page.context().close();
  });

  await check("search finds pages and highlights the term (Next page)", async () => {
    const page = await newPage();
    await page.goto(origin + "/");
    await page.click(".aa-DetachedSearchButton");
    await page.fill(".aa-Input", "slack");
    await page.waitForSelector(".aa-Item");
    const hrefs = await page.$$eval(".aa-Item a", (as) => as.map((a) => a.getAttribute("href")));
    assert(hrefs.includes("/community"), `results: ${hrefs.join(", ")}`);
    await page.click(".aa-Item a[href='/community']");
    await page.waitForURL("**/community");
    await page.waitForTimeout(800);
    assert((await page.$$("main mark")).length > 0, "no highlighted terms");
    noErrors(page);
    await page.context().close();
  });

  await check("search opens docs and highlights the term (Docusaurus page)", async () => {
    const page = await newPage();
    await page.goto(origin + "/");
    await page.click(".aa-DetachedSearchButton");
    await page.fill(".aa-Input", "kubernetes");
    await page.waitForSelector(".aa-Item");
    await page.keyboard.press("Enter");
    await page.waitForURL("**/docs/**");
    await page.waitForSelector("article mark", { timeout: 10000 });
    await page.context().close();
  });

  await check("mobile drawer opens, navigates and closes", async () => {
    const page = await newPage(375);
    await page.goto(origin + "/");
    await page.waitForTimeout(600);
    await page.click("button[aria-label='Toggle navigation bar']");
    await page.waitForSelector(".navbar-sidebar--show", { timeout: 5000 }).catch(() => {});
    assert(
      await page.$eval("nav.navbar", (n) => n.classList.contains("navbar-sidebar--show")),
      "drawer not open"
    );
    await page.click(".navbar-sidebar a.menu__link[href='/community']");
    await page.waitForURL("**/community");
    await page.waitForTimeout(600);
    assert(
      !(await page.$eval("nav.navbar", (n) => n.classList.contains("navbar-sidebar--show"))),
      "drawer still open"
    );
    noErrors(page);
    await page.context().close();
  });

  await check("skip link jumps to the content", async () => {
    const page = await newPage();
    await page.goto(origin + "/community");
    await page.waitForTimeout(600);
    // WebKit's Tab skips links unless the user turns that on, so focus it directly.
    if (name === "webkit") await page.focus("a[href='#__docusaurus_skipToContent_fallback']");
    else await page.keyboard.press("Tab");
    assert(
      (await page.evaluate(() => document.activeElement?.textContent)) === "Skip to main content",
      "first tab stop"
    );
    await page.keyboard.press("Enter");
    await page.waitForTimeout(300);
    // Known issues carried over from the Docusaurus site (to fix later): focus
    // does not stay on <main>, and Firefox does not scroll to it.
    if (name === "firefox") return page.context().close();
    const top = await page.evaluate(() =>
      Math.round(document.querySelector("main").getBoundingClientRect().top)
    );
    assert(Math.abs(top) <= 1, `main is ${top}px from the top of the viewport`);
    await page.context().close();
  });

  await check("hero tabs and FAQ respond", async () => {
    const page = await newPage();
    await page.goto(origin + "/");
    await page.waitForTimeout(600);
    await page.click("[aria-controls='hero-panel-clients']");
    assert(
      (await page.getAttribute("[aria-controls='hero-panel-clients']", "aria-selected")) === "true",
      "tab not selected"
    );
    await page.click("details summary");
    assert(await page.$eval("details", (d) => d.open), "FAQ item not open");
    noErrors(page);
    await page.context().close();
  });

  await browser.close();
}

server.close();
console.log(failures ? `\n✗ ${failures} check(s) failed` : "\n✓ all checks passed");
process.exit(failures ? 1 : 0);

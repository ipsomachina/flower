import assert from "node:assert/strict";
import { constants, existsSync } from "node:fs";
import { cp, mkdtemp, rm } from "node:fs/promises";
import { homedir, tmpdir } from "node:os";
import { join } from "node:path";
import { chromium, devices, firefox, webkit } from "playwright-core";

const playwrightTargets = [
  "chrome",
  "firefox",
  "webkit",
  "webkit-ios-emulated",
  "chrome-android-emulated",
  "firefox-android-emulated",
];

async function firefoxPath(directory) {
  if (process.env.FIREFOX_BIN) return process.env.FIREFOX_BIN;
  if (existsSync(firefox.executablePath()) || process.platform !== "darwin") return;
  const bundle = ["/Applications/Firefox.app", join(homedir(), "Applications/Firefox.app")].find(
    existsSync,
  );
  if (!bundle) return;
  // The macOS launcher may start its updater before reading profile preferences.
  // Give automation its own copy of the installed browser as well as a fresh profile.
  const copy = join(directory, "Firefox.app");
  await cp(bundle, copy, {
    recursive: true,
    verbatimSymlinks: true,
    mode: constants.COPYFILE_FICLONE,
  });
  return join(copy, "Contents/MacOS/firefox");
}

export function portableTargets() {
  return (process.env.FLOWER_MATRIX_TARGETS ?? "chrome").split(",").map((target) => target.trim());
}

/** Reopening terminates the browser and reuses only this target's temporary profile. */
export async function launchPlaywright(target, url) {
  if (!playwrightTargets.includes(target)) throw new Error(`Unknown browser target: ${target}`);
  const isFirefox = target.startsWith("firefox");
  const isWebKit = target.startsWith("webkit");
  const mobile = target.endsWith("-emulated");
  const device = mobile ? devices[isWebKit ? "iPhone 13" : "Pixel 7"] : undefined;
  const browserType = isFirefox ? firefox : isWebKit ? webkit : chromium;
  const options = {};
  if (isFirefox) {
    options.args = ["-no-remote"];
    options.firefoxUserPrefs = {
      "browser.startup.page": 0,
      "browser.sessionstore.resume_from_crash": false,
      ...(mobile && {
        "dom.w3c_touch_events.enabled": 1,
        "dom.w3c_touch_events.legacy_apis.enabled": true,
        "dom.maxtouchpoints.testing.value": 5,
      }),
    };
    // Desktop Gecko supports the phone viewport and touch, but not isMobile.
    if (device) Object.assign(options, { viewport: device.viewport, hasTouch: true });
  } else {
    if (!isWebKit) {
      options.channel = "chrome";
      options.executablePath =
        process.env.CHROME_BIN ??
        (existsSync(chromium.executablePath()) ? chromium.executablePath() : undefined);
    }
    if (device) Object.assign(options, device);
  }
  const directory = await mkdtemp(join(tmpdir(), `flower-${target}-`));
  const profile = join(directory, "profile");
  let context;
  async function start(address) {
    context = await browserType.launchPersistentContext(profile, options);
    // Gecko's startup tab can predate touch emulation. App tabs must all inherit the profile.
    const startupTabs = context.pages();
    const page = await context.newPage();
    for (const tab of startupTabs) await tab.close();
    await page.goto(address, { waitUntil: "domcontentloaded" });
    return page;
  }
  async function close() {
    try {
      await context?.close();
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  }
  try {
    if (isFirefox) {
      const executablePath = await firefoxPath(directory);
      // Stock Firefox speaks WebDriver BiDi. CI uses Playwright's pinned Gecko build.
      if (executablePath || !existsSync(firefox.executablePath())) options.channel = "moz-firefox";
      if (executablePath) options.executablePath = executablePath;
    }
    let page = await start(url);
    const capabilities = await page.evaluate(() => ({
      userAgent: navigator.userAgent,
      width: innerWidth,
      height: innerHeight,
      maxTouchPoints: navigator.maxTouchPoints,
      touchEvents: "ontouchstart" in window,
    }));
    if (device) {
      assert.equal(capabilities.width, device.viewport.width, `${target} viewport width`);
      // Desktop WebKit enables Touch Events under iPhone emulation but can still report zero.
      assert.ok(capabilities.touchEvents, `${target} must expose touch events`);
      if (!isWebKit) assert.ok(capabilities.maxTouchPoints > 0, `${target} must support touch`);
    }
    console.log(
      JSON.stringify({ target, engineVersion: context.browser().version(), ...capabilities }),
    );
    return {
      get page() {
        return page;
      },
      async reopen(address) {
        await context.close();
        page = await start(address);
      },
      async openTab(address) {
        const page = await context.newPage();
        await page.goto(address, { waitUntil: "domcontentloaded" });
        return page;
      },
      close,
    };
  } catch (error) {
    await close();
    throw error;
  }
}

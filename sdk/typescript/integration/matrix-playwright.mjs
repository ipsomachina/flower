import { constants, existsSync } from "node:fs";
import { cp, mkdtemp, rm } from "node:fs/promises";
import { homedir, tmpdir } from "node:os";
import { join } from "node:path";
import { chromium, devices, firefox } from "playwright-core";

const playwrightTargets = [
  "chrome",
  "firefox",
  "chrome-android-emulated",
  "firefox-android-emulated",
];

async function firefoxPath(directory) {
  if (process.env.FIREFOX_BIN) return process.env.FIREFOX_BIN;
  if (process.platform !== "darwin") return;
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

/** Reopening terminates the browser and reuses only this target's temporary profile. */
export async function launchPlaywright(target, url) {
  if (!playwrightTargets.includes(target)) throw new Error(`Unknown browser target: ${target}`);
  const isFirefox = target.startsWith("firefox");
  const mobile = target.endsWith("-android-emulated");
  const pixel = devices["Pixel 7"];
  const browserType = isFirefox ? firefox : chromium;
  const options = isFirefox
    ? {
        channel: "moz-firefox",
        args: ["-no-remote"],
        firefoxUserPrefs: {
          "browser.startup.page": 0,
          "browser.sessionstore.resume_from_crash": false,
          ...(mobile && {
            "dom.w3c_touch_events.enabled": 1,
            "dom.w3c_touch_events.legacy_apis.enabled": true,
            "dom.maxtouchpoints.testing.value": 5,
          }),
        },
        // Gecko desktop on the Android profile's viewport with touch enabled.
        // Firefox for Android has its own embedding and is not launched here.
        ...(mobile && { viewport: pixel.viewport, hasTouch: true }),
      }
    : {
        channel: "chrome",
        executablePath: process.env.CHROME_BIN,
        ...(mobile && { ...pixel }),
      };
  const directory = await mkdtemp(join(tmpdir(), `flower-${target}-`));
  const profile = join(directory, "profile");
  let context;
  async function start(address) {
    context = await browserType.launchPersistentContext(profile, options);
    const page = context.pages()[0] ?? (await context.newPage());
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
    if (isFirefox) options.executablePath = await firefoxPath(directory);
    const page = await start(url);
    const capabilities = await page.evaluate(() => ({
      userAgent: navigator.userAgent,
      width: innerWidth,
      height: innerHeight,
      maxTouchPoints: navigator.maxTouchPoints,
      touchEvents: "ontouchstart" in window,
    }));
    console.log(
      JSON.stringify({ target, engineVersion: context.browser().version(), ...capabilities }),
    );
    return {
      async reopen(address) {
        await context.close();
        await start(address);
      },
      async openTab(address) {
        const page = await context.newPage();
        await page.goto(address, { waitUntil: "domcontentloaded" });
      },
      close,
    };
  } catch (error) {
    await close();
    throw error;
  }
}

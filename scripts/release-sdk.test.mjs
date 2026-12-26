import { test, expect, afterAll } from "bun:test";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { publishSdk } from "./release-sdk.mjs";

const root = mkdtempSync(join(tmpdir(), "flower-sdk-test-"));
afterAll(() => rmSync(root, { recursive: true, force: true }));
const sdk = JSON.parse(readFileSync(new URL("../sdk/typescript/package.json", import.meta.url)));
mkdirSync(join(root, "package"));
function pack(name, overrides = {}) {
  const file = join(root, name + ".tgz");
  writeFileSync(join(root, "package/package.json"), JSON.stringify({ ...sdk, ...overrides }));
  execFileSync("tar", ["-czf", file, "package"], { cwd: root });
  return file;
}
const file = pack("sdk");

test("only the expected public SDK can be released on the matching tag", async () => {
  const wrong = pack("wrong", { name: "unrelated" });
  const redirected = pack("redirected", { publishConfig: { access: "public", registry: "https://example.org" } });
  for (const archive of [wrong, redirected])
    await expect(publishSdk(["--dry-run", "v1.0.0", archive])).rejects.toThrow("browser SDK");
  await expect(publishSdk(["--publish", "v1.0.0", file], { ref: "refs/heads/main" })).rejects.toThrow("matching GitHub tag");
});
test("publish the supplied bytes and reserve stable SDK uploads for stable releases", async () => {
  for (const mode of ["--dry-run", "--publish"]) {
    for (const tag of ["v0.1.0", "v0.2.0-rc.1"]) {
      let args;
      await publishSdk([mode, tag, file], {
        ref: `refs/tags/${tag}`,
        request: async () => new Response(null, { status: 404 }),
        run: (cmd, argv) => { expect(cmd).toBe("pnpm"); args = argv; },
      });
      expect(args.slice(0, 2)).toEqual(["publish", file]);
      expect(args).toContain("--ignore-scripts");
      const defer = tag.includes("-") && !sdk.version.includes("-");
      expect(args.includes("--dry-run")).toBe(mode === "--dry-run" || defer);
      expect(args[args.indexOf("--tag") + 1]).toBe(tag.includes("-") || sdk.version.includes("-") ? "next" : "latest");
    }
  }
});
test("registry errors and conflicting versions fail, byte-identical retries skip", async () => {
  const check = response => publishSdk(["--dry-run", "v1.0.0", file], {
    request: async () => response, run: () => { throw new Error("unexpected upload"); },
  });
  await expect(check(new Response(null, { status: 429 }))).rejects.toThrow("HTTP 429");
  await expect(check(Response.json({ dist: { integrity: "different" } }))).rejects.toThrow("Bump");
  const integrity = "sha512-" + createHash("sha512").update(readFileSync(file)).digest("base64");
  await check(Response.json({ dist: { integrity } }));
});

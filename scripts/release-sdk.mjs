#!/usr/bin/env node
// Run with the tested tarball, without installing development dependencies
// or executing package scripts in the job that has registry permissions.
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { resolve } from "node:path";

const registry = "https://registry.npmjs.org";
const sdk = JSON.parse(readFileSync(new URL("../sdk/typescript/package.json", import.meta.url)));

export async function publishSdk([mode, tag, file, ...extra], {
  request = fetch, run = execFileSync, ref = process.env.GITHUB_REF,
} = {}) {
  if (!["--dry-run", "--publish"].includes(mode) || !/^v\d+\.\d+\.\d+(-[\w.-]+)?$/.test(tag) || !file || extra.length)
    throw new Error("Usage: node scripts/release-sdk.mjs (--dry-run | --publish) vVERSION ARCHIVE");
  if (mode === "--publish" && ref !== `refs/tags/${tag}`)
    throw new Error("npm publication requires the matching GitHub tag");

  const archive = resolve(file);
  const pkg = JSON.parse(execFileSync("tar", ["-xOzf", archive, "package/package.json"], { encoding: "utf8" }));
  if (pkg.name !== sdk.name || pkg.version !== sdk.version || pkg.private ||
      pkg.publishConfig?.access !== "public" || pkg.publishConfig.registry || pkg.publishConfig.tag)
    throw new Error("Expected the public browser SDK from this checkout");

  const id = `${pkg.name}@${pkg.version}`;
  const response = await request(`${registry}/${pkg.name.replace("/", "%2f")}/${pkg.version}`, {
    signal: AbortSignal.timeout(30_000),
  });
  if (response.ok) {
    const integrity = "sha512-" + createHash("sha512").update(readFileSync(archive)).digest("base64");
    if ((await response.json()).dist?.integrity !== integrity)
      throw new Error(`${id} already exists with different content. Bump the SDK version.`);
    console.log(`Already published: ${id}`);
    return;
  }
  if (response.status !== 404) throw new Error(`npm returned HTTP ${response.status} for ${id}`);

  // Don't consume a stable SDK version on a release candidate. An unchanged
  // tarball would otherwise be stuck on 'next' when the stable tag arrives.
  const defer = tag.includes("-") && !pkg.version.includes("-");
  if (defer) console.log(`Holding ${id} for a stable Flower release.`);
  const channel = tag.includes("-") || pkg.version.includes("-") ? "next" : "latest";
  const args = ["publish", archive, "--no-git-checks", "--ignore-scripts",
    "--access", "public", "--registry", registry, "--tag", channel];
  if (mode === "--dry-run" || defer) args.push("--dry-run");
  run("pnpm", args, { stdio: "inherit" });
}

if (import.meta.main) await publishSdk(process.argv.slice(2));

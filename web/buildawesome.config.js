import { rmSync } from "node:fs";
import { validateSite } from "./tools/check-site.mjs";

export const directories = { input: ".", output: "_site", includes: "_includes", data: "_data" };

export default function(config) {
  config.ignores.add("docs/examples/**");
  config.ignores.add("docs/tools/**");
  config.ignores.add("tools/**");
  config.ignores.add("_lib/**");

  for (const asset of ["styles.css", "home.js", "favicon.svg", "social.svg", "social.png", "fonts", "flower.svg",
    "docs/assets/docs.css", "docs/assets/docs.js", "docs/assets/protocol"]) {
    config.addPassthroughCopy(asset);
  }
  config.addPassthroughCopy({ "../LICENSE": "LICENSE" });

  for (const example of ["quickstart", "snippets", "client"]) {
    config.addWatchTarget(`docs/examples/${example}/src/**/*.rs`);
  }
  config.addWatchTarget("../sdk/typescript/test/example.ts");
  config.addWatchTarget("../LICENSE");
  // Deployments upload the entire output tree, including any stale files.
  config.once("buildawesome.before", ({ outputMode, dryRun, incremental }) => {
    if (outputMode === "fs" && !dryRun && !incremental) {
      rmSync(new URL("./_site", import.meta.url), { recursive: true, force: true });
    }
  });
  config.on("buildawesome.after", ({ directories }) => validateSite(directories.output));

  return {
    templateFormats: ["html", "11ty.js"],
    htmlTemplateEngine: false,
  };
}

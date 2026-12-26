# CI and releases

A matching `vVERSION` tag pushed to `ipsomachina/flower` starts
[Release](.github/workflows/release.yml). **Run workflow** defaults to a
dry run. Use it on a branch to build and test everything without registry
credentials. Branches cannot publish.

## Downloads

[GitHub Releases](https://github.com/ipsomachina/flower/releases) carries
`flower-vVERSION-TARGET.tar.gz` for Linux and macOS and
`flower-vVERSION-TARGET.zip` for Windows. Each archive contains
`cargo-flower` (the server and operator CLI), `flower-bench`, the Goblin Pizza
Wasm guest, the README and the MIT and fork license notices.

| Platform | x86-64 | ARM64 |
| --- | --- | --- |
| Linux (glibc) | `x86_64-unknown-linux-gnu` | `aarch64-unknown-linux-gnu` |
| macOS | `x86_64-apple-darwin` | `aarch64-apple-darwin` |
| Windows | `x86_64-pc-windows-msvc` | `aarch64-pc-windows-msvc` |

Compare the archive's SHA-256 with its entry in `SHA256SUMS`. On Linux,
download both files into an empty directory and run
`sha256sum --check --ignore-missing SHA256SUMS`. Extract the archive and
run these commands from its directory (use `.exe` on Windows).

```sh
./cargo-flower --help
./flower-bench --preset smoke --server-binary ./cargo-flower --guest-wasm ./goblin_pizza.wasm
```

Put `cargo-flower` on your PATH to use `cargo flower`. Building your own
guests requires Rust and the `wasm32-unknown-unknown` target. For `--auth`,
build the [authenticated guest](crates/flower-bench/README.md) separately.

## One-time setup

- Create a `crates-io` GitHub environment with a `CARGO_REGISTRY_TOKEN`
  secret that can publish the production crates and the two vendored forks.
  A repository secret also works. Confirm the publisher owns the existing
  crates and can create any new ones.
- Create an `npm` environment. Confirm publishing rights for
  `@ipsomachina/flower-browser`. For the first publish, if needed, set its
  `NPM_TOKEN` secret to a granular npm token authorized to publish to the
  scope from CI. Once the package exists, configure
  [npm trusted publishing](https://docs.npmjs.com/trusted-publishers/)
  for GitHub Actions, repository `ipsomachina/flower`, workflow
  `release.yml`, environment `npm`, with direct publishing enabled.
  Remove the bootstrap secret after switching to trusted publishing.
- Restrict deployment environments to release tags. Allow the repository's
  `GITHUB_TOKEN` to publish GHCR packages and GitHub Releases. Only the image
  and release jobs request the respective write permissions. Set the image
  visibility to public after initial publication for anonymous pulls.

## Prepare a release

Choose an unused version. The examples below use `0.0.20261231`.
Do not reuse the existing `v0.0.20261105` tag.

```sh
nix develop
version=0.0.20261231
bun scripts/release.mjs --set-version "$version"
bun scripts/release.mjs --check --tag "v$version"
bun scripts/release.mjs --dry-run --tag "v$version"
```

The version helper updates the 12 production crates, their versioned path
dependencies and both Cargo lockfiles. SemVer prereleases such as
`0.2.0-rc.1` work. Omit build metadata for compatibility with Docker tags.
Bump the independently versioned `flower-redb` and `flower-openraft` forks
and their exact requirements if you change them. Crates marked
`publish = false` stay private, including the benchmark crate.

Set the SDK's independent version in [package.json](sdk/typescript/package.json)
whenever its published contents change, including the README. A prerelease SDK
goes to `next`. A stable SDK goes to `latest` only with a stable Flower tag.
A Flower prerelease tests a stable SDK without consuming its version.
The private website build package stays out of npm.

```sh
pnpm --dir sdk/typescript install --frozen-lockfile
pnpm --dir sdk/typescript test
pnpm --dir sdk/typescript run check
archive=$(mktemp -d)/flower-sdk.tgz
pnpm --dir sdk/typescript pack --out "$archive"
FLOWER_TEST_ARCHIVE="$archive" pnpm --dir sdk/typescript run test:pack
node scripts/release-sdk.mjs --dry-run "v$version" "$archive"
```

Review and commit the manifests and lockfiles. Once the release commit is
on `main`, tag that commit and push the tag.

```sh
git tag "v$version" main
git push origin "v$version"
```

## Checks and publication order

1. The tag must match the checked-out production manifests. The workflow
   runs [CI](.github/workflows/ci.yml), [macOS TLS](.github/workflows/macos-tls.yml)
   and the [browser SDK tests](.github/workflows/typescript-sdk.yml) at the
   same commit. These cover Rust formatting, Clippy, Linux and Windows tests,
   Nix, website and protocol checks, compiled examples, container startup
   and restart, and SDK consumers in Chromium, Firefox and WebKit.
2. The locked Nix shell runs Cargo's multi-package dry run against all 14
   crate archives. Staging copies the workspace, adds the root MIT license to
   first-party crates, and turns both local patches into versioned paths so
   Cargo can order the uploads. The staged lockfile can change when the forks
   become workspace members. The original checkout stays untouched.
3. Nix supplies Node.js and pnpm. The SDK job packs once, checks that archive
   in an empty consumer, runs the integration and browser suites against it,
   and rehearses publication. Native runners build the six binary bundles
   with Rust 1.99.1 and the platform linker. Each runner extracts its archive,
   deploys the guest, and runs a benchmark audit against the packaged server.
   CI checks the complete set of filenames before creating `SHA256SUMS`.
4. Only after every check succeeds does the workflow publish crates in
   dependency order, then the tested SDK tarball, then the Linux amd64 image
   at `ghcr.io/ipsomachina/flower:VERSION` with provenance and an SBOM. Stable
   images also receive `latest`. The final job verifies all checksums, uploads
   the archives and checksum file to a draft with generated notes, and publishes
   it as a GitHub Release or prerelease.

To resume a failure, rerun failed jobs. Alternatively, dispatch **Release**
on the original tag with **dry_run** unchecked. A public GitHub Release skips
all publication jobs, so retrying it leaves the image tags in place. For a
partial release, the crates.io check skips existing non-yanked versions by
name and version alone. The npm step skips an existing version only when its
SHA-512 integrity matches. Registry errors, yanked crates and conflicting
SDK contents stop the release. A retry can replace assets on an unfinished
draft and leaves public releases alone. A source change requires a new tag
and fresh versions for any changed packages.

## Run the image

```sh
export FLOWER_ADMIN_TOKEN='replace-with-your-admin-token'
docker run --rm --name flower \
  -p 127.0.0.1:8080:8080 \
  -e FLOWER_ADMIN_TOKEN \
  -v flower-data:/data \
  ghcr.io/ipsomachina/flower:latest
```

The default command starts a single node with ID 1. Data belongs to UID/GID
10001. Give bind mounts matching ownership or use a named volume as above.
The image installs `cargo-flower` under `/usr/local/bin/flower`. Arguments
after the image replace its default command (`--help`, `status`, `serve`, etc.).
Build guest modules outside the runtime image with a Rust toolchain.

For a cluster, supply `serve --dir /data --id … --http 0.0.0.0:8080
--raft 0.0.0.0:9000 --bootstrap …`, the appropriate peer credentials and
network-addressable member endpoints. The default keeps Raft on loopback.
See the
[operations guide](web/docs/guides/operations.html) for TLS and topology.

### Local image checks

```sh
docker build -t flower:local .
bash scripts/test-image.sh flower:local
```

See [Cargo publishing](https://doc.rust-lang.org/cargo/commands/cargo-publish.html),
[versioned path dependencies](https://doc.rust-lang.org/cargo/reference/specifying-dependencies.html#multiple-locations),
and [GitHub's GHCR publishing guide](https://docs.github.com/en/actions/tutorials/publish-packages/publish-docker-images).

# Installing nuthatch

The short version is in the [README](../README.md#install). This page is the detail behind it.

## The installer

```sh
curl -fsSL https://nuthatch-indexer.com/install.sh | sh
export PATH="$HOME/.local/bin:$PATH"
```

It downloads the prebuilt binary for your platform from the latest release, verifies its SHA-256, and
installs it to `~/.local/bin` (override with `NUTHATCH_INSTALL_DIR`). No compiler is involved, so
whichever rustc you happen to have is irrelevant.

A stock macOS shell does not have `~/.local/bin` on its `PATH`, so right after installing,
`nuthatch` is "command not found" until you run `export PATH="$HOME/.local/bin:$PATH"`. Put that line
in `~/.zshrc` (or `~/.bashrc`) to keep it for new terminals. Many Linux distributions already add the
directory when it exists; if yours does not, the same line applies. The installer itself is served from
the website and lives in its own repository, so this is documented here rather than changed there.

Prebuilt binaries are published for five targets, attached to every release with their checksums:

| Platform | Target | Prebuilt |
|---|---|---|
| macOS, Apple Silicon | `aarch64-apple-darwin` | yes |
| Linux x86_64 | `x86_64-unknown-linux-gnu` | yes |
| Linux x86_64, static | `x86_64-unknown-linux-musl` | default binary only, from the release after 5.16.0 |
| Linux aarch64 | `aarch64-unknown-linux-gnu` | yes, from the release after 4.11.0 |
| macOS, Intel | `x86_64-apple-darwin` | default binary only, from the release after 5.16.0 |
| anything else | - | **no** - build from source |

The Intel Mac binary is cross-compiled on an Apple Silicon runner and needs macOS 10.12 or newer.
The weekly live smoke (`live-smoke.yml`) runs the published binary on an Intel CI runner
(`macos-15-intel`), from `init` to a first row on mainnet.

On a platform without a prebuilt binary the installer stops and prints the source-build command
below rather than installing something that will not run.

## Linux requirements

The Linux binary is dynamically linked and needs one thing, measured off the published artifact
with `objdump -T` rather than inferred.

**glibc 2.35 or newer.** This is the measured ABI floor, read with `objdump -T` from the published
binary: 4.1.0 references `hypot` and `hypotf` at `GLIBC_2.35`, where libm re-versioned them, and
4.10.1 still does (read the same way on 2026-10-05; nothing newer than 2.35 is referenced). It is
also the glibc the release is *built* on (`ubuntu-22.04` in `.github/workflows/release.yml`), which is
a coincidence and not the reason: up to 4.0.2 the binary referenced nothing newer than `GLIBC_2.34`
and ran on RHEL 9, and stating the build baseline as the requirement once wrongly excluded it
([#978](https://github.com/nuthatch-org/nuthatch/issues/978)). The floor is what the loader checks.
The aarch64 binary has the same floor: built on `ubuntu-22.04-arm` (glibc 2.35), it references `hypot`
and `hypotf` at `GLIBC_2.35` and nothing newer, read the same way off a 4.11.0 build on 2026-10-06
([#1961](https://github.com/nuthatch-org/nuthatch/issues/1961)).

**No C++ runtime.** The binary links `libc`, `libm` and `libgcc`. Releases before 4.1 embedded DuckDB,
which is C++, and also needed libstdc++ from GCC 11 (`GLIBCXX_3.4.29`).

Debian 12 and Ubuntu 22.04 clear it. RHEL 9 and Amazon Linux 2023 ship glibc 2.34: they ran 4.0.x and
need the source build from 4.1.0 on, or the static build below.

**The static build.** `nuthatch-x86_64-unknown-linux-musl.tar.gz` is statically linked and needs no glibc,
so it is the one for Alpine and for distributions older than glibc 2.35. It uses musl's allocator rather than the
jemalloc the glibc build carries, so its memory and allocation speed under load are unmeasured and it
publishes no `nuthatch_jemalloc_*` gauges. Prefer the glibc build where it runs; the installer does.

## Verifying a download

The SHA-256 sidecar beside each tarball tells you the file did not corrupt in transit, and nothing
more: whoever could replace the tarball could replace the sidecar in the same breath. Every release
binary therefore carries a **build provenance attestation**, signed by GitHub's identity for the
workflow run that produced it and recorded in a public transparency log. It needs no key from us,
only the [GitHub CLI](https://cli.github.com) signed in with your own account (`gh auth login`):

```sh
gh attestation verify nuthatch-x86_64-unknown-linux-gnu.tar.gz --repo nuthatch-org/nuthatch \
  --signer-workflow nuthatch-org/nuthatch/.github/workflows/release.yml --source-ref refs/tags/v<version>
```

That answers what a checksum cannot: which repository, which workflow and which tag built the file.
All three flags bind it. `--repo` alone accepts an attestation from any workflow on any branch of the
repository, and without `--repo` one from any repository at all. `--source-ref` names the tag of the
release you downloaded: `refs/tags/v5.17.2` for 5.17.2. The release workflow runs the same verification
against its own assets before it publishes, so a release whose provenance does not verify never
becomes public, and it refuses a tag whose commit is on neither `main` nor its release branch.

### Software bill of materials

Every binary tarball and the embeddable engine's module ship a CycloneDX 1.5 JSON SBOM beside them:
`nuthatch-x86_64-unknown-linux-gnu.cdx.json` for `nuthatch-x86_64-unknown-linux-gnu.tar.gz`,
`nuthatch-events.cdx.json` for `nuthatch-events.wasm`. It lists what that build compiles and links,
read from the graph Cargo resolves for its target and features, so the `scaled`, `graph` and `flight`
SBOMs each name their own crates. Each crate carries its declared licence and, from crates.io,
Cargo.lock's SHA-256; a crate only a build script or a proc macro uses has scope `excluded`. The Rust
standard library of the pinned toolchain is listed too. One commit yields the same SBOM byte for byte,
and the release refuses to write one naming a licence `deny.toml` does not allow.

The SBOM is a subject of the same attestation as its tarball, so it verifies the same way:

```sh
gh attestation verify nuthatch-x86_64-unknown-linux-gnu.cdx.json --repo nuthatch-org/nuthatch \
  --signer-workflow nuthatch-org/nuthatch/.github/workflows/release.yml --source-ref refs/tags/v<version>
```

`nuthatch-engine.js` has no SBOM: it is the project's own host files joined together, with nothing
installed or fetched. To produce one for a build of your own, run
`cargo run --release --manifest-path tools/sbom/Cargo.toml -- --manifest-path Cargo.toml --target <triple> --out sbom.cdx.json -- <feature flags>`.

## Building from source

This is the only route on a platform without a prebuilt binary, and for the `scaled`, `graph` and
`flight` variants on an Intel Mac.

**A C compiler is required** on every platform, which the prebuilt route does not need: several
dependencies (`ring`, `zstd-sys`, `blst`) compile C through the `cc` crate. **On Linux with glibc,
`make` is required too**: only there is the allocator crate `tikv-jemalloc-sys` used (see the
`cfg(all(target_os = "linux", not(target_env = "musl")))` block in `Cargo.toml`), and it builds jemalloc
from C source with `make`. A minimal system (a slim container, a fresh cloud image) may have neither;
without `make` the build stops with a panic in that crate's `build.rs`, `failed to execute command: No
such file or directory`, which names neither tool. Install them first: `sudo apt install
build-essential` on Debian and Ubuntu, `sudo dnf groupinstall "Development Tools"` on Fedora and RHEL.
On macOS the allocator crate is not built, so `make` is not needed for it; `xcode-select --install`
supplies the C compiler. That macOS part is read from `Cargo.toml`/`Cargo.lock` and **not verified on
macOS**.
Reproduced on Debian 13 with `cc` present and `make` absent: jemalloc's configure step passes and
`make` then fails to spawn (a scratch crate depending on `tikv-jemalloc-sys` 0.6, 2026-12-08).

```sh
rustup toolchain install 1.95.0
cargo +1.95.0 install --git https://github.com/nuthatch-org/nuthatch nuthatch
```

The toolchain pin is load-bearing. `rust-toolchain.toml` pins 1.95.0 because `dbsp` hits a
next-trait-solver ICE on 1.97, and **that file does not apply to `cargo install --git`**, which builds
in a temporary directory of its own. Without `+1.95.0`, a 1.97 default toolchain fails after a full
dependency build with `error: could not compile dbsp` and installs nothing
([#534](https://github.com/nuthatch-org/nuthatch/issues/534)).

The Intel Mac source build is not in CI; only the published binary is run, weekly, by the live smoke.
If a build fails, an issue with the error is welcome.

## Container images

Published per release to `ghcr.io/nuthatch-org/nuthatch`: `:<version>` for embedded mode,
`:<version>-scaled` for the scaled build and `:<version>-flight` for Flight SQL. The image ships the
same binary attached to the release, so the two cannot drift. Its base is `debian:bookworm-slim`
(glibc 2.36), pinned by digest, which must stay at or above the release builder's glibc.
`:latest` is the newest stable release: a prerelease or a patch on an older line never moves it.

The images are pushed only once the release has passed every gate the binaries pass, and each pushed
digest carries a build provenance attestation:

```sh
gh attestation verify oci://ghcr.io/nuthatch-org/nuthatch:<version> --repo nuthatch-org/nuthatch \
  --signer-workflow nuthatch-org/nuthatch/.github/workflows/release.yml --source-ref refs/tags/v<version>
```

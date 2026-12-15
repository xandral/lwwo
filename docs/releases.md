# Preparing a release

The workspace version in `Cargo.toml`, the `lwwo --version` output, the
`## X.Y.Z` section in [CHANGELOG.md](../CHANGELOG.md) and the tag
`vX.Y.Z` identify the same build. The changelog section supplies the
release notes. A new release needs a new three-part version and an updated
`Cargo.lock`. A tag is the publication trigger.

## Local checks

These commands run in a source checkout with the
[build prerequisites](installation.md#build-from-source), `make`, `tar`
and either `sha256sum` or `shasum`.

```sh
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
make test-dist
```

- `make dist` builds for the native host, validates all packaged examples
  offline and writes `target/dist/lwwo-X.Y.Z-TARGET.tar.gz` and its
  `.sha256` companion alongside `install.sh`.
- `make test-install` uses temporary files and a simulated download server
  to exercise platform selection, version pinning, checksum failure and
  replacement safeguards. It needs no compiler or network.
- `make test-dist` includes those checks and installs the actual archive
  into a temporary home. It runs the generated workflow and both larger
  examples, including the deliberate retry and the exact CSV output.
  Process tests require local loopback sockets.

On x86-64 Linux, for example, the static build needs `musl-tools` and
`rustup target add x86_64-unknown-linux-musl`, then
`make test-dist TARGET=x86_64-unknown-linux-musl`. The test host must be
able to run the selected binary.

## Rehearse on GitHub

The **Test and release** workflow checks pull requests and pushes to `main`
on Linux. A manual **Run workflow** also builds the four release targets
on matching runners, checks static linking on Linux and exercises the
archives. An assembly job verifies each digest again and produces a
`release` artifact with the archives, individual checksums, `install.sh`,
`SHA256SUMS` and `notes.md`. A manual run always stops there.

## Publish

A push of `vX.Y.Z` triggers the same checks. A mismatched version, missing
changelog entry, missing target, bad checksum or failed test stops the
release. Only the final job has permission to write repository contents.
It creates a GitHub Release for the existing tag using the verified assets.
The job never replaces an existing release.

After publication, a fresh download using the
[installation guide](installation.md#install-a-release) verifies that the
published files are available together. If publication fails during upload,
the maintainer checks for an incomplete draft before retrying. Published
binaries retain their original version and checksum.

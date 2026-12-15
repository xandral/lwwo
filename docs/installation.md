# Installing and upgrading lwwo

The [releases page](https://github.com/xandral/lwwo/releases) lists published
versions. A binary release includes `install.sh`, `SHA256SUMS` and a pair of
`.tar.gz` and `.tar.gz.sha256` files per platform. A source checkout also
supports [building locally](#build-from-source).

## Install a release

The installer needs a POSIX shell, `curl`, `tar` with gzip support and either
`sha256sum` or `shasum`. It installs one executable in `$HOME/.local/bin`,
leaving shell profiles, services and data directories alone.

In a new directory, these commands download the installer and show its options.

```sh
curl -fsSL --proto '=https' --proto-redir '=https' \
  https://github.com/xandral/lwwo/releases/latest/download/install.sh -o install.sh
sh install.sh --help
```

After review, the following commands install the latest release for the
current user and select it for the current shell.

```sh
sh install.sh
export PATH="$HOME/.local/bin:$PATH"
command -v lwwo
lwwo --version
```

For a team deployment, a fixed version keeps clients and services on the
same build. This example installs `v0.1.0` in a separate directory for testing.

```sh
sh install.sh --version 0.1.0 --bin-dir "$HOME/lwwo-0.1.0/bin"
"$HOME/lwwo-0.1.0/bin/lwwo" --version
```

The installer checks the package against the release's `SHA256SUMS`, reads
only the executable from the archive and runs `--version` in a private staging
directory. An identical install leaves the executable alone. Replacing a
different file requires `--replace`. A symbolic link or a directory at the
destination stops the installation even with that option.

Checksums detect a corrupted download. Trust in both the installer and the
manifest comes from the release source. The packages have no separate
publisher signature or Apple notarization.

## Install offline

The matching files can be transferred to another host along with `install.sh`.
These are the target names in release archives.

| Machine | Target |
| --- | --- |
| Linux, Intel or AMD 64-bit | `x86_64-unknown-linux-musl` |
| Linux, ARM64 | `aarch64-unknown-linux-musl` |
| macOS, Intel | `x86_64-apple-darwin` |
| macOS, Apple silicon | `aarch64-apple-darwin` |

For example, with the three files for Apple silicon in one directory,
the installer reads the adjacent checksum without a network request.

```sh
sh install.sh --archive lwwo-0.1.0-aarch64-apple-darwin.tar.gz
```

For a manual installation, the following commands verify and extract that
same archive. On Linux, `sha256sum -c` also works. The extracted directory
contains the examples and documentation referenced by the README.

```sh
bundle=lwwo-0.1.0-aarch64-apple-darwin
shasum -a 256 -c "$bundle.tar.gz.sha256" && tar -xzf "$bundle.tar.gz"
cd "$bundle"
export PATH="$PWD/bin:$PATH"
lwwo --version
```

## Verify the installation

In a writable directory, these commands use only the installed executable
and the host's `echo` command.

```sh
lwwo init
lwwo check hello.yaml
lwwo local hello.yaml --param name=Ada
```

The output includes `Hello, Ada!` and ends with `hello: success`. The file
`hello.yaml` remains available for editing. A second `lwwo init` leaves it
alone. `lwwo init another.yaml` creates another copy.

| Symptom | First check |
| --- | --- |
| `lwwo` is missing or reports an old version | `command -v lwwo` shows the selected copy. The installation directory goes first on `PATH` in each new shell. |
| No matching download | The release must contain `SHA256SUMS` and an archive for the machine. A checkout can build the native binary below. |
| SHA-256 mismatch | Discard the suspect download and obtain the archive and checksum from a trusted copy of the same release. |
| Cannot bind a local port | `lwwo local` needs loopback sockets. `lwwo check` and `lwwo tui --demo` work without a listener. |
| The command works locally but fails on a worker | Each task's program, scripts and input files must be available to the worker's service account. |

## Build from source

A source build needs [Rust via rustup](https://rustup.rs/), a C toolchain
for bundled SQLite and the Protocol Buffers compiler. The repository pins
Rust. On macOS, the Xcode command line tools and `brew install protobuf`
provide the build tools. On Debian or Ubuntu the packages are
`build-essential` and `protobuf-compiler`.

```sh
git clone https://github.com/xandral/lwwo.git
cd lwwo
cargo build --release --locked
export PATH="$PWD/target/release:$PATH"
lwwo --version
```

`make dist` produces an archive, checksum and installer in `target/dist/`
and prints the exact command to install that build. The three files can
be transferred together to a compatible host. A native GNU/Linux build
needs a compatible glibc. The [release guide](releases.md) describes the checks.

## Upgrade and rollback

**CLI only.** A new installer can replace a regular executable atomically
with `sh install.sh --version X.Y.Z --replace`, using the original `--bin-dir`
if applicable. The version is the three-part number without the leading
`v`. A failed verification leaves the previous binary in place. The same
procedure can reinstall a previous client version.

**Persistent services.** An executable replacement leaves running processes
on their current code. The master migrates its database at startup and
refuses a newer schema. Rolling upgrades between different versions have no
compatibility guarantee.

1. Review the [changelog](../CHANGELOG.md). Install the new version into
   a separate directory, run the verification above, and retain the old
   executable. Check service paths as well as the shell's `PATH`.
2. Record active schedules, pause them and stop manual submissions. Allow
   queued runs and active tasks to finish. Check `lwwo runs` and `lwwo workers`.
3. Run `lwwo backup` and keep a copy off the master. Stop workers and the
   master, or stop the standalone service. Save a consistent copy of the
   stopped installation, including configuration, CA, tokens, worker state,
   database, logs and any custom storage paths. Protect the copies as secrets.
   The [SQLite snapshot](operations.md#credentials-and-backups) covers only the database.
4. Switch the service paths together. Start the master, then workers.
   Check `lwwo status`, `lwwo workers` and a known safe test run before restoring
   submissions and resuming the previously active schedules. Paused times
   are skipped by `lwwo resume`.
5. If verification fails, stop the new services before rollback. Restore
   the stopped installation and the matching old binaries together.
   Reconcile external effects of any work performed since the snapshot
   before accepting new runs. A database restore cannot undo task outputs.

## Remove the CLI

For the default installation, removing `$HOME/.local/bin/lwwo` removes the
executable. Service managers and their data need separate handling. A
service that depends on the executable must be stopped before removal.

#!/bin/sh
# A fake release server and small archives exercise every platform without
# network access. test-dist.sh separately runs the actual native executable.
set -eu
installer="$PWD/install.sh"
assemble="$PWD/packaging/release.sh"
tmp=$(mktemp -d "${TMPDIR:-/tmp}/lwwo-install.XXXXXXXX")
trap 'rm -rf "$tmp"' EXIT
trap 'exit 1' HUP INT TERM
cd "$tmp"
export HOME="$PWD/test home" PATH="$PWD/tools:$PATH" SERVER="$PWD/releases"
mkdir -p tools packages "$SERVER/latest/download" "$SERVER/download"
cat > tools/uname <<'SH'
#!/bin/sh
case "$1" in
    -s) echo "$SYSTEM" ;;
    -m) echo "$ARCH" ;;
    *) exit 1 ;;
esac
SH
cat > tools/curl <<'SH'
#!/bin/sh
set -eu
while [ "$#" -gt 0 ] && [ "$1" != --output ]; do shift; done
case "$3" in
    https://github.com/xandral/lwwo/releases/*)
        cp "$SERVER/${3#https://github.com/xandral/lwwo/releases/}" "$2" ;;
    *) exit 1 ;;
esac
SH
chmod +x tools/uname tools/curl
release="$SERVER/download/v1.2.3"
for target in x86_64-unknown-linux-musl aarch64-unknown-linux-musl \
              x86_64-apple-darwin aarch64-apple-darwin; do
    bundle="lwwo-1.2.3-$target"
    mkdir -p "$bundle/bin"
    printf '#!/bin/sh\n# %s\necho "lwwo 1.2.3"\n' "$target" > "$bundle/bin/lwwo"
    COPYFILE_DISABLE=1 tar -czf "packages/$bundle.tar.gz" "$bundle"
    (
        cd packages
        if command -v sha256sum >/dev/null 2>&1; then
            sha256sum "$bundle.tar.gz"
        else
            shasum -a 256 "$bundle.tar.gz"
        fi > "$bundle.tar.gz.sha256"
    )
done
cp "$installer" install.sh
printf '## 1.2.3\nTest release.\n## 1.2.2\nOld notes.\n' > CHANGELOG.md
sh "$assemble" 1.2.3 packages "$release" > assembly.log
grep -q 'Test release' "$release/notes.md"
if grep -q 'Old notes' "$release/notes.md"; then exit 1; fi
printf 'broken\n' >> "packages/$bundle.tar.gz"
if sh "$assemble" 1.2.3 packages damaged > assembly.log 2>&1; then
    echo 'Assembly accepted a modified archive' >&2
    exit 1
fi
cp "$release/SHA256SUMS" "$SERVER/latest/download/"
export SYSTEM ARCH
for platform in Linux:x86_64 Linux:aarch64 Darwin:x86_64 Darwin:arm64; do
    SYSTEM=${platform%:*}
    ARCH=${platform#*:}
    case "$SYSTEM" in
        Linux) suffix=unknown-linux-musl ;;
        Darwin) suffix=apple-darwin ;;
    esac
    cpu=$ARCH
    if [ "$cpu" = arm64 ]; then cpu=aarch64; fi
    bin="$PWD/bin $platform"
    sh "$installer" --bin-dir "$bin" > install.log
    cmp "lwwo-1.2.3-$cpu-$suffix/bin/lwwo" "$bin/lwwo"
    sh "$installer" --bin-dir "$bin" --version 1.2.3 > install.log
    grep -q 'already installed' install.log
done

# Leave an existing file in place on every kind of failure, including when
# an upgrade was explicitly requested.
dest="$HOME/.local/bin/lwwo"
mkdir -p "$HOME/.local/bin"
printf 'existing\n' > "$dest"
reject() {
    if sh "$installer" "$@" > install.log 2>&1; then
        printf 'Unexpected installation success for %s\n' "$*" >&2
        exit 1
    fi
    grep -qx 'existing' "$dest"
}
reject --version 1.2.3
reject --bin-dir --replace
reject --replace --version '../bad'
reject --replace --version 1.2.3 --archive missing
reject --replace --archive "$release/lwwo-1.2.3-x86_64-apple-darwin.tar.gz"
reject --replace --version 1.2.4
ARCH=unknown
reject --replace
ARCH=arm64
archive="$release/lwwo-1.2.3-aarch64-apple-darwin.tar.gz"
mkdir offline
local_archive="$PWD/offline/${archive##*/}"
cp "$archive" "$local_archive"
reject --replace --archive "$local_archive"
grep -Fq "expected $local_archive and $local_archive.sha256" install.log
mv "$local_archive" offline/saved.tar.gz
cp "$archive.sha256" "$local_archive.sha256"
reject --replace --archive "$local_archive"
grep -Fq "expected $local_archive and $local_archive.sha256" install.log
cat "$archive.sha256" >> "$SERVER/latest/download/SHA256SUMS"
reject --replace
cp "$archive" good.tar.gz
printf 'broken\n' > "$archive"
reject --replace --version 1.2.3
grep -q 'SHA-256 mismatch' install.log
mv good.tar.gz "$archive"
ln -s "$dest" tools/lwwo
reject --replace --archive "$archive" --bin-dir tools
test -L tools/lwwo
sh "$installer" --replace --archive "$archive" > install.log
test "$("$dest" --version)" = "lwwo 1.2.3"
test -z "$(find "$HOME" -name '.lwwo-install.*' -print)"
echo 'Installer selection, verification and replacement checks passed.'

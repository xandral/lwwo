#!/bin/sh
# Assemble exactly four tested packages in a fresh directory. Publication
# is a separate step, so the same checks run in a manual release rehearsal.
set -eu
version=$1
packages=$2
output=$3
checksum() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$@"
    else
        shasum -a 256 "$@"
    fi
}
printf '%s\n' "$version" | grep -Eq '^[0-9]+\.[0-9]+\.[0-9]+$' ||
    { echo "Expected a release version X.Y.Z" >&2; exit 1; }
mkdir "$output"
awk -v version="$version" '
    /^## / { selected = ($2 == version); next }
    selected { print }
' CHANGELOG.md > "$output/notes.md"
grep -q '[^[:space:]]' "$output/notes.md" ||
    { echo "Missing changelog for $version" >&2; exit 1; }
printf '\n[Installation and upgrades](https://github.com/xandral/lwwo/blob/v%s/docs/installation.md)\n' \
    "$version" >> "$output/notes.md"

cp install.sh "$output/"
for target in x86_64-unknown-linux-musl aarch64-unknown-linux-musl \
              x86_64-apple-darwin aarch64-apple-darwin; do
    archive="lwwo-$version-$target.tar.gz"
    cp "$packages/$archive" "$output/"
    (
        cd "$output"
        checksum "$archive" > "$archive.sha256"
    )
    cmp "$packages/$archive.sha256" "$output/$archive.sha256"
done
(
    cd "$output"
    checksum install.sh > SHA256SUMS
    cat ./*.tar.gz.sha256 >> SHA256SUMS
    checksum -c SHA256SUMS
)

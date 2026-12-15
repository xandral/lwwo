#!/bin/sh
# Build the executable and package only the public files listed here.
set -eu

host=$(rustc -vV | sed -n 's/^host: //p')
target=${1:-$host}
if [ "$target" = "$host" ]; then
    cargo build --locked --release --target-dir target -p lwwo
    binary=target/release/lwwo
else
    cargo build --locked --release --target-dir target --target "$target" -p lwwo
    binary="target/$target/release/lwwo"
fi

version=$("$binary" --version)
version=${version#lwwo }
bundle="lwwo-$version-$target"
mkdir -p target/dist
stage=$(mktemp -d target/dist/stage.XXXXXXXX)
trap 'rm -rf "$stage"' EXIT
trap 'exit 1' HUP INT TERM
root="$stage/$bundle"
mkdir -p "$root/bin" "$root/docs/images" "$root/examples/dags"
cp "$binary" "$root/bin/lwwo"
cp README.md CHANGELOG.md LICENSE "$root/"
cp install.sh "$stage/"
cp "$stage/install.sh" "$root/"
cp docs/configuration.md docs/database.md docs/decisions.md docs/design.md \
    docs/installation.md docs/operations.md docs/releases.md docs/status.md "$root/docs/"
cp docs/images/lwwo.png docs/images/tui.png docs/images/run-events.svg "$root/docs/images/"
cp examples/master.toml examples/worker.toml examples/sales.csv "$root/examples/"
cp examples/dags/hello.yaml examples/dags/etl_sales.yaml examples/dags/sales_report.yaml \
    "$root/examples/dags/"
"$root/bin/lwwo" check "$root"/examples/dags/*.yaml
COPYFILE_DISABLE=1 tar -czf "$stage/$bundle.tar.gz" -C "$stage" "$bundle"
(
    cd "$stage"
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$bundle.tar.gz"
    else
        shasum -a 256 "$bundle.tar.gz"
    fi
) > "$stage/$bundle.tar.gz.sha256"

if [ "${2:-}" = --test ]; then
    sh packaging/test-dist.sh "$PWD/$stage/$bundle.tar.gz" "$version"
fi
mv "$stage/install.sh" "$stage/$bundle.tar.gz" "$stage/$bundle.tar.gz.sha256" target/dist/
printf 'Created target/dist/%s.tar.gz, checksum and installer.\n' "$bundle"
printf 'Install locally with: sh target/dist/install.sh --archive target/dist/%s.tar.gz\n' "$bundle"

#!/bin/sh
# Exercise the exact archive from a new directory without a checkout on PATH.
set -eu
archive=$1
version=$2
name=${archive##*/}
installer=${archive%/*}/install.sh
tmp=$(mktemp -d "${TMPDIR:-/tmp}/lwwo-dist.XXXXXXXX")
trap 'rm -rf "$tmp"' EXIT
trap 'exit 1' HUP INT TERM
cd "$tmp"
export HOME="$PWD/test home"
export PATH="$HOME/.local/bin:$PATH"

sh "$installer" --archive "$archive"
test "$(command -v lwwo)" = "$HOME/.local/bin/lwwo"
test "$(lwwo --version)" = "lwwo $version"
tar -xzf "$archive"
root="$PWD/${name%.tar.gz}"
cmp "$installer" "$root/install.sh"
cmp "$(command -v lwwo)" "$root/bin/lwwo"
test -s "$root/docs/installation.md"
test -s "$root/CHANGELOG.md"

lwwo init
cmp hello.yaml "$root/examples/dags/hello.yaml"
lwwo check hello.yaml
lwwo local hello.yaml --param name=Ada > hello.log
grep -F 'Hello, Ada!' hello.log
grep -Fx 'hello: success' hello.log
test ! -e lwwo-data

cd "$root"
bin/lwwo check examples/dags/*.yaml --next 3
bin/lwwo local examples/dags/etl_sales.yaml --param country=FR > etl.log
grep -F 'clean · attempt 2 · success' etl.log
grep -Fx 'etl_sales: success' etl.log
bin/lwwo local examples/dags/sales_report.yaml \
    --param input="$PWD/examples/sales.csv" --param output="$PWD/reports" > sales.log
grep -Fx 'sales_report: success' sales.log
diff -u - reports/*/report.csv <<'EXPECTED'
country,amount_cents
DE,1100
FR,1050
IT,1850
TOTAL,4000
EXPECTED
printf 'Verified the installation and all three workflows from %s\n' "$name"

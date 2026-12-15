#!/bin/sh
# Install the native lwwo executable from a release or a local archive.
set -eu

usage() {
    cat <<'HELP'
Usage: sh install.sh [--version X.Y.Z | --archive FILE] [--bin-dir DIR] [--replace]

  --version X.Y.Z  Install a specific release (default: latest).
  --archive FILE   Install offline from a .tar.gz and its adjacent .sha256.
  --bin-dir DIR    Directory for the executable (default: $HOME/.local/bin).
  --replace        Allow replacement of an existing regular file named lwwo.
  -h, --help       Show this help.

No sudo, shell profile changes or service restarts.
HELP
}

fail() {
    printf 'lwwo installer: %s\n' "$*" >&2
    exit 1
}

download() {
    curl -q --proto '=https' --proto-redir '=https' --fail --silent --show-error \
        --location --retry 2 --connect-timeout 15 --max-time 180 --output "$2" "$1" ||
        fail "cannot download $1. Check the release at $releases or use --archive."
}

# Only a single matching row may supply the filename and digest. Never pass
# paths from a downloaded manifest to a checksum tool or a shell.
select_archive() {
    awk -v target="$target" '
        $2 ~ ("^lwwo-[0-9]+\\.[0-9]+\\.[0-9]+-" target "\\.tar\\.gz$") {
            if (NF != 2 || length($1) != 64 || $1 !~ /^[0-9a-f]+$/) exit 1
            count++
            print $1, $2
        }
        END { if (count != 1) exit 1 }
    ' "$1"
}

install_lwwo() {
    version=
    archive=
    bin_dir=
    replace=no
    while [ "$#" -gt 0 ]; do
        case "$1" in
            -h|--help) usage; exit 0 ;;
            --replace) replace=yes ;;
            --version|--archive|--bin-dir)
                case "${2:-}" in
                    ''|-*) fail "$1 needs a value. See --help." ;;
                esac
                case "$1" in
                    --version) version=$2 ;;
                    --archive) archive=$2 ;;
                    --bin-dir) bin_dir=$2 ;;
                esac
                shift ;;
            *) fail "unknown option '$1'. See --help." ;;
        esac
        shift
    done

    if [ -n "$version" ]; then
        [ -z "$archive" ] || fail "choose either --version or --archive"
        case "$version" in
            *[!0-9.]*|.*|*.|*..*) fail "expected --version X.Y.Z" ;;
            *.*.*.*) fail "expected --version X.Y.Z" ;;
            *.*.*) ;;
            *) fail "expected --version X.Y.Z" ;;
        esac
    fi

    platform=$(uname -s)
    arch=$(uname -m)
    case "$arch" in
        arm64|aarch64) arch=aarch64 ;;
        x86_64|amd64) arch=x86_64 ;;
        *) fail "unsupported architecture $arch on $platform" ;;
    esac
    case "$platform" in
        Darwin) target="$arch-apple-darwin" ;;
        Linux)
            target="$arch-unknown-linux-musl"
            # Native builds from 'make dist' can also use the host's glibc.
            case "$archive" in
                *-"$arch"-unknown-linux-gnu.tar.gz) target="$arch-unknown-linux-gnu" ;;
            esac ;;
        *) fail "unsupported system $platform. Releases support Linux and macOS." ;;
    esac

    if [ -z "$bin_dir" ]; then
        [ -n "${HOME:-}" ] || fail "set HOME or pass --bin-dir DIR"
        bin_dir="$HOME/.local/bin"
    fi
    case "$bin_dir" in /*) ;; *) bin_dir="$PWD/$bin_dir" ;; esac
    dest="$bin_dir/lwwo"
    if [ -L "$dest" ] || { [ -e "$dest" ] && [ ! -f "$dest" ]; }; then
        fail "$dest is a link or special file. Choose a different --bin-dir."
    fi

    mkdir -p "$bin_dir" || fail "choose a writable directory with --bin-dir"
    stage=$(mktemp -d "$bin_dir/.lwwo-install.XXXXXXXX")
    trap 'rm -rf "$stage"' EXIT
    trap 'exit 1' HUP INT TERM

    if [ -n "$archive" ]; then
        case "$archive" in /*) ;; *) archive="$PWD/$archive" ;; esac
        if [ ! -f "$archive" ] || [ ! -f "$archive.sha256" ]; then
            fail "expected $archive and $archive.sha256"
        fi
        checksums="$archive.sha256"
    else
        command -v curl >/dev/null 2>&1 || fail "install curl or use --archive"
        releases=https://github.com/xandral/lwwo/releases
        source_url="$releases/latest/download"
        if [ -n "$version" ]; then source_url="$releases/download/v$version"; fi
        checksums="$stage/SHA256SUMS"
        download "$source_url/SHA256SUMS" "$checksums"
    fi

    row=$(select_archive "$checksums") || fail "expected a single SHA-256 entry for $target"
    digest=${row%% *}
    name=${row#* }
    selected=${name#lwwo-}
    selected=${selected%%-*}
    if [ -n "$archive" ]; then
        [ "$name" = "${archive##*/}" ] || fail "checksum filename does not match the archive"
        cp "$archive" "$stage/archive.tar.gz"
    else
        [ -z "$version" ] || [ "$version" = "$selected" ] ||
            fail "expected version $version, found $selected"
        # Pin the download even if the latest release changed in the meantime.
        printf 'Downloading %s\n' "$name"
        download "$releases/download/v$selected/$name" "$stage/archive.tar.gz"
    fi

    if command -v sha256sum >/dev/null 2>&1; then
        actual=$(sha256sum < "$stage/archive.tar.gz")
    elif command -v shasum >/dev/null 2>&1; then
        actual=$(shasum -a 256 < "$stage/archive.tar.gz")
    else
        fail "install sha256sum or shasum to verify the archive"
    fi
    [ "${actual%% *}" = "$digest" ] || fail "SHA-256 mismatch for $name"
    tar -xOzf "$stage/archive.tar.gz" "${name%.tar.gz}/bin/lwwo" > "$stage/lwwo" ||
        fail "missing executable in $name"
    chmod 755 "$stage/lwwo"
    reported=$("$stage/lwwo" --version) || fail "cannot run the $target binary"
    [ "$reported" = "lwwo $selected" ] || fail "unexpected version in $name"

    if [ -f "$dest" ] && [ -x "$dest" ] && cmp -s "$stage/lwwo" "$dest"; then
        printf '%s is already installed in %s\n' "$reported" "$bin_dir"
    else
        if [ "$replace" = yes ]; then
            mv -f "$stage/lwwo" "$dest"
        elif [ -e "$dest" ]; then
            fail "$dest already exists. To update it, pass --replace."
        else
            ln "$stage/lwwo" "$dest" || fail "cannot install $dest"
        fi
        printf 'Installed %s in %s\n' "$reported" "$bin_dir"
    fi
    if [ "$(command -v lwwo || :)" != "$dest" ]; then
        if [ "$bin_dir" = "${HOME:-}/.local/bin" ]; then
            printf '%s\n' "For this shell: export PATH=\"\$HOME/.local/bin:\$PATH\""
        else
            printf 'Put %s first on PATH to use this copy of lwwo.\n' "$bin_dir"
        fi
    fi
    printf 'First workflow: lwwo init\nThen run:       lwwo local hello.yaml\n'
}

install_lwwo "$@"

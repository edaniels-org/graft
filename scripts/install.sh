#!/bin/sh
# install.sh - Install graft binary from GitHub Releases
#
# Usage:
#   curl -fsSL https://graft.run/install.sh | sh
#
# Options:
#   --install-dir <dir>  Install to specified directory (default: ~/.local/bin)
#   --version <version>  Install specific version (default: latest)
#   --help               Show this help message
#
# Environment variables:
#   GRAFT_INSTALL_DIR    Alternative to --install-dir flag

set -e

# Configuration
REPO="edaniels/graft"
BINARY_NAME="graft"
DEFAULT_INSTALL_DIR="${HOME}/.local/bin"

# Colors (disabled if not a tty)
if [ -t 1 ]; then
    RED='\033[0;31m'
    GREEN='\033[0;32m'
    YELLOW='\033[1;33m'
    NC='\033[0m'
else
    RED=''
    GREEN=''
    YELLOW=''
    NC=''
fi

say() {
    printf "${GREEN}==>${NC} %s\n" "$1"
}

say_verbose() {
    printf "    %s\n" "$1"
}

err() {
    printf "${RED}error:${NC} %s\n" "$1" >&2
    exit 1
}

need_cmd() {
    if ! command -v "$1" >/dev/null 2>&1; then
        err "need '$1' (command not found)"
    fi
}

# Detect OS
detect_os() {
    os="$(uname -s)"
    case "$os" in
        Linux) echo "linux" ;;
        Darwin) echo "darwin" ;;
        *) err "Unsupported operating system: $os" ;;
    esac
}

# Detect architecture
detect_arch() {
    arch="$(uname -m)"
    case "$arch" in
        x86_64|amd64) echo "amd64" ;;
        aarch64|arm64) echo "arm64" ;;
        *) err "Unsupported architecture: $arch" ;;
    esac
}

# Verify SHA256 checksum
verify_checksum() {
    file="$1"
    expected="$2"

    if command -v sha256sum >/dev/null 2>&1; then
        actual="$(sha256sum "$file" | awk '{print $1}')"
    elif command -v shasum >/dev/null 2>&1; then
        actual="$(shasum -a 256 "$file" | awk '{print $1}')"
    else
        printf "${YELLOW}warning:${NC} %s\n" "Neither sha256sum nor shasum found, skipping checksum verification" >&2
        return 0
    fi

    if [ "$actual" != "$expected" ]; then
        err "Checksum verification failed for $file
  Expected: $expected
  Actual:   $actual"
    fi
}

# Gives up on a server that stops answering
curl_get() {
    curl -fsSL --connect-timeout 30 --speed-limit 1 --speed-time 30 "$@"
}

# Download file using curl or wget
download() {
    url="$1"
    output="$2"

    if command -v curl >/dev/null 2>&1; then
        if ! curl_get -o "$output" "$url"; then
            err "Failed to download: $url"
        fi
    elif command -v wget >/dev/null 2>&1; then
        if ! wget -q -T 30 -O "$output" "$url"; then
            err "Failed to download: $url"
        fi
    else
        err "need 'curl' or 'wget' (neither found)"
    fi
}

# Get the latest release tag from GitHub using the direct download URL
# (avoids API rate limits).
github_get_latest_version() {
    url="https://github.com/${REPO}/releases/latest/download/version.txt"

    if command -v curl >/dev/null 2>&1; then
        version="$(curl_get "$url" 2>/dev/null)" || err "Failed to fetch latest release."
    elif command -v wget >/dev/null 2>&1; then
        version="$(wget -q -T 30 -O - "$url" 2>/dev/null)" || err "Failed to fetch latest release."
    else
        err "need 'curl' or 'wget' (neither found)"
    fi

    echo "$version" | tr -d '[:space:]'
}

# Get asset download URL from GitHub release (direct URL, no API).
github_get_asset_url() {
    tag="$1"
    asset_name="$2"

    echo "https://github.com/${REPO}/releases/download/${tag}/${asset_name}"
}

show_help() {
    cat << EOF
Install graft - Local-first remote development platform

Usage: install.sh [OPTIONS]

Options:
    --install-dir <dir>  Install to specified directory (default: ~/.local/bin)
    --version <version>  Install specific version tag (default: latest)
    --help               Show this help message

Environment variables:
    GRAFT_INSTALL_DIR    Alternative to --install-dir flag

Examples:
    # Install latest version
    curl -fsSL https://graft.run/install.sh | sh

    # Install specific version to custom directory
    curl -fsSL https://graft.run/install.sh | sh -s -- --version v0.1.0 --install-dir /usr/local/bin
EOF
}

# Removes the download and ends by the given signal, as a script that called this one expects.
# dash and busybox do not run the EXIT trap after a signal.
end_by_signal() {
    rm -rf "$TMP_DIR"
    trap - EXIT "$1"
    kill -"$1" $$
}

main() {
    # Parse arguments
    INSTALL_DIR="${GRAFT_INSTALL_DIR:-$DEFAULT_INSTALL_DIR}"
    VERSION=""

    while [ $# -gt 0 ]; do
        case "$1" in
            --install-dir)
                if [ -z "${2:-}" ]; then
                    err "--install-dir requires a directory argument"
                fi
                INSTALL_DIR="$2"
                shift 2
                ;;
            --version)
                if [ -z "${2:-}" ]; then
                    err "--version requires a version argument"
                fi
                VERSION="$2"
                shift 2
                ;;
            --help|-h)
                show_help
                exit 0
                ;;
            *)
                err "Unknown option: $1"
                ;;
        esac
    done

    # Detect platform
    OS="$(detect_os)"
    ARCH="$(detect_arch)"
    PLATFORM="${OS}-${ARCH}"

    say "Detected platform: ${PLATFORM}"

    # Check for supported platform
    case "$PLATFORM" in
        linux-amd64|linux-arm64|darwin-arm64)
            ;;
        darwin-amd64)
            err "macOS Intel (darwin-amd64) is not supported. Only Apple Silicon (darwin-arm64) is available."
            ;;
        *)
            err "Unsupported platform: $PLATFORM"
            ;;
    esac

    # Get version
    if [ -z "$VERSION" ]; then
        say "Fetching latest version..."
        VERSION="$(github_get_latest_version)"
        if [ -z "$VERSION" ]; then
            err "Could not determine latest version"
        fi
    fi

    say "Installing graft ${VERSION}..."

    # Create temp directory
    TMP_DIR="$(mktemp -d)"
    trap 'rm -rf "$TMP_DIR"' EXIT
    trap 'end_by_signal HUP' HUP
    trap 'end_by_signal INT' INT
    trap 'end_by_signal TERM' TERM

    BINARY_NAME_PLATFORM="graft-${PLATFORM}"

    # Download checksums and binary
    say "Downloading checksums..."
    CHECKSUMS_URL="$(github_get_asset_url "$VERSION" "checksums.txt")"
    download "$CHECKSUMS_URL" "$TMP_DIR/checksums.txt"

    say "Downloading ${BINARY_NAME_PLATFORM}..."
    BINARY_URL="$(github_get_asset_url "$VERSION" "${BINARY_NAME_PLATFORM}")"
    download "$BINARY_URL" "$TMP_DIR/${BINARY_NAME_PLATFORM}"

    # Get expected checksum for our binary
    EXPECTED_CHECKSUM="$(grep "${BINARY_NAME_PLATFORM}$" "$TMP_DIR/checksums.txt" | awk '{print $1}')"

    if [ -z "$EXPECTED_CHECKSUM" ]; then
        err "Could not find checksum for ${BINARY_NAME_PLATFORM}"
    fi

    # Verify checksum
    say "Verifying checksum..."
    verify_checksum "$TMP_DIR/${BINARY_NAME_PLATFORM}" "$EXPECTED_CHECKSUM"
    say_verbose "Checksum OK: ${EXPECTED_CHECKSUM}"

    # Install binary
    say "Installing to ${INSTALL_DIR}..."
    mkdir -p "$INSTALL_DIR"
    INSTALL_DIR="$(CDPATH='' cd -- "$INSTALL_DIR" && pwd)"
    if [ -d "$INSTALL_DIR/graft" ]; then
        err "$INSTALL_DIR/graft is a directory. Choose another one with --install-dir"
    fi
    # The first step can be a copy, which must not leave half a graft
    mv "$TMP_DIR/${BINARY_NAME_PLATFORM}" "$INSTALL_DIR/.graft.new"
    chmod +x "$INSTALL_DIR/.graft.new"
    mv -f "$INSTALL_DIR/.graft.new" "$INSTALL_DIR/graft"

    # Link gr to graft, unless it is something else already
    HELP="'graft --help'"
    GR="$INSTALL_DIR/gr"
    GR_TARGET="graft"
    if [ -e "$GR" ] || [ -L "$GR" ]; then
        GR_TARGET="$(readlink "$GR" || true)"
    fi
    case "$GR_TARGET" in
        graft|*/graft)
            ln -sf graft "$GR"
            HELP="$HELP (or 'gr --help')"
            ;;
        *)
            say_verbose "Not linking gr to graft, since $GR is something else"
            ;;
    esac

    say "Installation complete!"
    echo ""

    SHELL_NAME="$(basename "${SHELL:-/bin/sh}")"

    # Check if install dir is in PATH
    case ":$PATH:" in
        *":$INSTALL_DIR:"*)
            ;;
        *)
            case "$INSTALL_DIR" in
                "$HOME"/*) PATH_DIR="\$HOME${INSTALL_DIR#"$HOME"}" ;;
                *) PATH_DIR="$INSTALL_DIR" ;;
            esac
            printf "${YELLOW}Note:${NC} %s\n" "${INSTALL_DIR} is not in your PATH."
            echo ""
            echo "Add it to your shell configuration:"
            echo ""
            case "$SHELL_NAME" in
                bash)
                    echo "    echo 'export PATH=\"${PATH_DIR}:\$PATH\"' >> ~/.bashrc"
                    ;;
                zsh)
                    echo "    echo 'export PATH=\"${PATH_DIR}:\$PATH\"' >> ~/.zshrc"
                    ;;
                fish)
                    echo "    fish_add_path \"${PATH_DIR}\""
                    ;;
                *)
                    echo "    export PATH=\"${PATH_DIR}:\$PATH\""
                    ;;
            esac
            echo ""
            ;;
    esac

    echo "To enable shell integration, add to your shell config:"
    echo ""
    case "$SHELL_NAME" in
        bash)
            echo "    echo 'eval \"\$(graft activate bash)\"' >> ~/.bashrc"
            echo ""
            echo "Then: source ~/.bashrc"
            ;;
        zsh)
            echo "    echo 'eval \"\$(graft activate zsh)\"' >> ~/.zshrc"
            echo ""
            echo "Then: source ~/.zshrc"
            ;;
        fish)
            echo "    echo 'graft activate fish | source' >> ~/.config/fish/config.fish"
            echo ""
            echo "Then: source ~/.config/fish/config.fish"
            ;;
        *)
            echo "    eval \"\$(graft activate bash)\"    # or zsh"
            ;;
    esac
    echo ""

    if [ "$OS" = "darwin" ]; then
        echo "To have the daemon start automatically on login:"
        echo ""
        echo "    graft daemon service install"
        echo ""
    fi

    echo "Run $HELP to get started."
}

main "$@"

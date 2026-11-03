#!/bin/bash
set -e
cd "$(dirname "${BASH_SOURCE[0]}")/.."

# Default values
TARGET_ARCH=""
BUMP_VERSION=false

show_help() {
    echo "Axon Binary Builder"
    echo "Usage: ./dev/build-binaries.sh [options]"
    echo ""
    echo "Options:"
    echo "  --arch <amd64|arm64>   Build for a specific target architecture (uses cargo-zigbuild)"
    echo "  --native               Build natively for the host system using local cargo"
    echo "  --bump                 Increment patch version before building (e.g. 0.1.0 -> 0.1.1)"
    echo "  -h, --help             Show this help message"
}

# Parse arguments
while [[ "$#" -gt 0 ]]; do
    case $1 in
        --arch) TARGET_ARCH="$2"; shift ;;
        --native) TARGET_ARCH="native" ;;
        --bump|--patch) BUMP_VERSION=true ;;
        -h|--help) show_help; exit 0 ;;
        *) echo "Unknown option: $1"; show_help; exit 1 ;;
    esac
    shift
done

if [ "$BUMP_VERSION" = true ]; then
    ./dev/bump-version.sh
fi

if [ -z "$TARGET_ARCH" ]; then
    TARGET_ARCH="native"
fi

mkdir -p release

if [ "$TARGET_ARCH" = "native" ]; then
    echo "Building natively for host system ($(uname -m))..."
    
    echo "--> Building axon-server and axon-cli..."
    cargo build --release -p axon-server -p axon-cli
    
    cp target/release/axon-server release/
    cp target/release/axon-cli release/
    
    if command -v strip &>/dev/null; then
        strip release/axon-server release/axon-cli 2>/dev/null || true
    fi
    
    echo "Success! Binaries built and copied to ./release/"
else
    # Cross-compilation build for target arch using cargo-zigbuild
    if [ "$TARGET_ARCH" != "amd64" ] && [ "$TARGET_ARCH" != "arm64" ]; then
        echo "Error: Unsupported architecture: $TARGET_ARCH. Must be 'amd64' or 'arm64'."
        exit 1
    fi
    
    TARGET_TRIPLE="x86_64-unknown-linux-musl"
    if [ "$TARGET_ARCH" = "arm64" ]; then
        TARGET_TRIPLE="aarch64-unknown-linux-musl"
    fi
    
    echo "Building for target architecture: $TARGET_ARCH ($TARGET_TRIPLE)..."
    
    # Configure path to include Homebrew rustup and cargo bin
    RUSTUP_BIN=""
    if command -v rustup &>/dev/null; then
        RUSTUP_BIN="$(dirname "$(rustup which rustc 2>/dev/null || echo '')" 2>/dev/null || echo '')"
    fi
    export PATH="$HOME/.cargo/bin:$RUSTUP_BIN:/opt/homebrew/bin:/usr/local/bin:$PATH"
    
    # If running directly on a Linux machine with matching arch, use native cargo
    if [[ "$(uname -s)" == "Linux" ]] && [[ ( "$TARGET_ARCH" == "amd64" && "$(uname -m)" == "x86_64" ) || ( "$TARGET_ARCH" == "arm64" && "$(uname -m)" == "aarch64" ) ]]; then
        echo "--> Detected matching native Linux system. Using native cargo..."
        cargo build --release -p axon-server -p axon-cli
        cp target/release/axon-server release/
        cp target/release/axon-cli release/
    else
        # Verify cargo-zigbuild is installed
        if ! command -v cargo-zigbuild &> /dev/null; then
            echo "Error: cargo-zigbuild is not installed."
            echo "Please install it by running: cargo install cargo-zigbuild"
            echo "Also ensure 'zig' is installed (e.g. brew install zig)"
            exit 1
        fi
        
        echo "--> Adding target $TARGET_TRIPLE..."
        rustup target add "$TARGET_TRIPLE" 2>/dev/null || true
        
        echo "--> Building via cargo-zigbuild ($TARGET_TRIPLE)..."
        cargo zigbuild --target "$TARGET_TRIPLE" --no-default-features --release -p axon-server -p axon-cli
        
        cp "target/$TARGET_TRIPLE/release/axon-server" release/
        cp "target/$TARGET_TRIPLE/release/axon-cli" release/
    fi
    
    if command -v strip &>/dev/null; then
        strip release/axon-server release/axon-cli 2>/dev/null || true
    fi
    
    echo "Success! $TARGET_ARCH ($TARGET_TRIPLE) binaries built and copied to ./release/"
fi

ls -lh release/axon-server release/axon-cli

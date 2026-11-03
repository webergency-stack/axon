#!/bin/bash
set -e
cd "$(dirname "${BASH_SOURCE[0]}")/.."

# Read current version from Cargo.toml
CURRENT_VERSION=$(grep '^version = ' Cargo.toml | head -1 | cut -d '"' -f 2)

if [ -z "$CURRENT_VERSION" ]; then
    echo "Error: Could not determine current version from Cargo.toml"
    exit 1
fi

show_help() {
    echo "Axon Version Manager"
    echo "Usage: ./dev/bump-version.sh [patch|minor|major|<version>] [options]"
    echo ""
    echo "Options:"
    echo "  patch, --patch       Increment patch number (default, e.g. 0.1.0 -> 0.1.1)"
    echo "  minor, --minor       Increment minor number (e.g. 0.1.0 -> 0.2.0)"
    echo "  major, --major       Increment major number (e.g. 0.1.0 -> 1.0.0)"
    echo "  <version>            Set explicit version (e.g. 0.1.2)"
    echo "  -c, --current        Print current version and exit"
    echo "  -h, --help           Show this help message"
}

if [ "$1" = "-c" ] || [ "$1" = "--current" ]; then
    echo "$CURRENT_VERSION"
    exit 0
fi

if [ "$1" = "-h" ] || [ "$1" = "--help" ]; then
    show_help
    exit 0
fi

# Parse semver components
IFS='.' read -r MAJOR MINOR PATCH <<< "$CURRENT_VERSION"

TARGET="$1"
if [ -z "$TARGET" ] || [ "$TARGET" = "patch" ] || [ "$TARGET" = "--patch" ]; then
    NEW_PATCH=$((PATCH + 1))
    NEW_VERSION="${MAJOR}.${MINOR}.${NEW_PATCH}"
elif [ "$TARGET" = "minor" ] || [ "$TARGET" = "--minor" ]; then
    NEW_MINOR=$((MINOR + 1))
    NEW_VERSION="${MAJOR}.${NEW_MINOR}.0"
elif [ "$TARGET" = "major" ] || [ "$TARGET" = "--major" ]; then
    NEW_MAJOR=$((MAJOR + 1))
    NEW_VERSION="${NEW_MAJOR}.0.0"
else
    # Validate explicit version format (X.Y.Z)
    if [[ ! "$TARGET" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
        echo "Error: Invalid version format '$TARGET'. Must be semantic version X.Y.Z (e.g. 0.1.2)"
        exit 1
    fi
    NEW_VERSION="$TARGET"
fi

echo "Bumping version: $CURRENT_VERSION -> $NEW_VERSION"

# Update root Cargo.toml
sed -i.bak "s/^version = \"$CURRENT_VERSION\"/version = \"$NEW_VERSION\"/" Cargo.toml && rm -f Cargo.toml.bak

# Update member crate Cargo.tomls where applicable
for crate_toml in crates/*/Cargo.toml; do
    if [ -f "$crate_toml" ]; then
        sed -i.bak "s/^version = \"$CURRENT_VERSION\"/version = \"$NEW_VERSION\"/" "$crate_toml" && rm -f "${crate_toml}.bak"
    fi
done

# Update client-ts package.json
if [ -f "client-ts/package.json" ]; then
    sed -i.bak "s/\"version\": \"$CURRENT_VERSION\"/\"version\": \"$NEW_VERSION\"/" client-ts/package.json && rm -f client-ts/package.json.bak
fi

echo "Successfully updated version to $NEW_VERSION"

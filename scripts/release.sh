#!/usr/bin/env bash
set -euo pipefail

target=$1
: "${VERSION:?Usage: VERSION=0.42.0 make $target}"
tag="v$VERSION"

if git show-ref --verify --quiet "refs/tags/$tag"; then
    echo "Tag $tag already exists locally" >&2
    exit 1
fi

manifests=(crates/*/Cargo.toml crates/aves/macros/Cargo.toml)
current_version() {
    sed -n -E '/^\[package\]/,/^\[/s/^version = "([^"]+)"$/\1/p'
}

case "$target" in
    prep_release)
        current=$(current_version < crates/aves/Cargo.toml)
        sed -i -E "s/^version = \"$current\"$/version = \"$VERSION\"/; s/version = \"=$current\"/version = \"=$VERSION\"/g" "${manifests[@]}"
        cargo update --workspace
        git commit -m "chore(ci): prepare release $tag" -- "${manifests[@]}" Cargo.lock
        ;;
    release)
        prepared=$(git show HEAD:crates/aves/Cargo.toml | current_version)
        if [[ $prepared != "$VERSION" ]]; then
            echo "HEAD has version $prepared, not $VERSION; merge the version bump first" >&2
            exit 1
        fi
        git tag -m 'Aves Release' "$tag"
        git push --tags
        gh release create "$tag" --verify-tag --generate-notes
        ;;
esac

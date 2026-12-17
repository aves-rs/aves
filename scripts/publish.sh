#!/usr/bin/env bash
set -euo pipefail

: "${RELEASE_TAG:?RELEASE_TAG is required}"
version=${RELEASE_TAG#v}
# Dependency order. aves-utils is git-only.
packages=(aves_macros aves aves-kea aves-corv aves-tyto)
metadata=$(cargo metadata --no-deps --format-version 1)
for package in "${packages[@]}"; do
    actual=$(jq -er --arg name "$package" '.packages[] | select(.name == $name) | .version' <<< "$metadata")
    if [[ "$actual" != "$version" ]]; then
        echo "::error::$package is $actual, expected $version"
        exit 1
    fi
done

for package in "${packages[@]}"; do
    index=$(curl -fsS --retry 3 "https://index.crates.io/av/es/$package")
    state=$(jq -ers --arg v "$version" '
        if length == 0 then error("empty crate index")
        elif any(.[]; .vers == $v and .yanked) then error("version is yanked")
        elif any(.[]; .vers == $v) then "published"
        else "missing" end' <<< "$index")
    if [[ "$state" == published ]]; then
        echo "Skipping $package $version (already published)"
        continue
    fi
    cargo publish --package "$package"
done

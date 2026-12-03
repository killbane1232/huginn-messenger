#!/bin/sh
set -eu
version=$(tr -d '[:space:]' < RNS_VERSION)
printf '%s' "$version" | grep -Eq '^[0-9]+\.[0-9]+\.[0-9]+(-[a-zA-Z0-9.-]+)?$'
if [ "$#" -gt 0 ]; then
  test "$1" = "rns-v$version"
  test "$(git rev-parse "$1^{commit}")" = "$(git rev-parse HEAD)"
  git merge-base --is-ancestor HEAD origin/reticulum
fi

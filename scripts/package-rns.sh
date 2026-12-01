#!/bin/sh
set -eu
sh scripts/check-rns-release.sh
version=$(tr -d '[:space:]' < RNS_VERSION)
os=$(go env GOOS)
arch=$(go env GOARCH)
out="dist/huginn-core_rns-v${version}_${os}_${arch}"
mkdir -p "$out"
go build -trimpath -o "$out/huginn-core" .
go build -trimpath -buildmode=c-shared -o "$out/libhuginn_messenger.so" .
cp README.md LICENSE RNS_VERSION "$out/"
cp -R licenses "$out/"
cp -R examples/rns "$out/"
tar -C "$out" -czf "$out.tar.gz" .

GO ?= go
.PHONY: all test build library package check-release
all: build
build:
	mkdir -p dist
	$(GO) build -trimpath -o dist/huginn-core .
test:
	$(GO) test ./...
library:
	mkdir -p dist
	$(GO) build -trimpath -buildmode=c-shared -o dist/libhuginn_messenger.so .
check-release:
	sh scripts/check-rns-release.sh
package:
	sh scripts/package-rns.sh

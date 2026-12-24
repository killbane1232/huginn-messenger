.PHONY: all build test test-network check
all: build
build:
	cargo build --locked --release -p huginn-cli
test:
	cargo test --locked --workspace
test-network:
	@test -n "$(MUNINN_TEST_BINARY)" || { echo "Set MUNINN_TEST_BINARY"; exit 1; }
	MUNINN_TEST_BINARY="$(abspath $(MUNINN_TEST_BINARY))" cargo test --locked --workspace -- --ignored --test-threads=1
check:
	cargo fmt --all -- --check
	cargo clippy --locked --workspace --all-targets -- -D warnings

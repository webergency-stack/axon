.PHONY: help build release test clippy fmt docker docker-run clean package-linux

help:
	@echo "Axon Message Queue Build & Deployment Commands:"
	@echo "  make build          Build release binaries for host platform"
	@echo "  make test           Run workspace tests"
	@echo "  make clippy         Run clippy linter with -D warnings"
	@echo "  make fmt            Check code formatting"
	@echo "  make build-linux    Build Linux binaries (x86_64 and aarch64)"
	@echo "  make package-linux  Create Linux release tarballs (.tar.gz)"
	@echo "  make docker         Build Docker image locally"
	@echo "  make docker-run     Run Axon container locally"

build:
	cargo build --release -p axon-server -p axon-cli

test:
	cargo test --workspace

clippy:
	cargo clippy --workspace --all-targets -- -D warnings

fmt:
	cargo fmt --all -- --check

build-linux:
	./scripts/build-linux.sh all

package-linux:
	./scripts/package-release.sh

docker:
	docker build -t webergency/axon:latest .

docker-run:
	docker compose up -d

clean:
	cargo clean
	rm -rf dist/

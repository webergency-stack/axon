---
title: "Webergency Stack Core — Shared Rust Foundation & Delivery Pipeline"
date: "2026-11-03"
artifact_contract: "ce-unified-plan/v1"
artifact_readiness: "requirements-only"
product_contract_source: "ce-brainstorm"
execution: "code"
---

## Goal Capsule

- **Objective:** Establish `webergency-stack-core`, an open-source foundational Rust library crate with feature flags (`auth`, `http-server`, `http-client`, `cli`), and an automated delivery pipeline (crates.io publishing + GitHub Releases OS packages), standardizing zero-trust Ed25519 administrative request signing, async HTTP primitives, and CLI tooling across `axon`, `aether`, and downstream services.
- **Product Authority:** Owns the shared cross-binary cryptographic and transport primitives. Axon message broker engines and Aether container sandboxing stay isolated in their respective codebases.
- **Open Blockers:** None.

---

## Product Contract

### Summary
`webergency-stack-core` is an open-source, feature-gated Rust foundation library that unifies Ed25519 request signing and verification, an async HTTP server and signed client engine, and shared CLI tooling into a single codebase. It enables all daemons (`axon-server`, `aether-daemon`) and CLIs (`axon`, `aether`) to share one auditable security protocol, eliminating code duplication while keeping compile times and binary sizes minimal via tree-shakable Cargo features.

### Problem Frame
Currently, `axon` and `aether` manage HTTP servers, administrative security, CLI options, and release scripts independently:
- **Security Drift:** Authentication implementations diverge between simple bearer tokens, local socket checks, and raw HTTP parsing.
- **Duplicated Infrastructure:** Both projects maintain near-identical shell installers, package metadata (`.deb`, `.rpm`, `.pkg.tar.zst`), and HTTP route dispatchers.
- **Micro-Package Friction:** Splitting shared primitives into half a dozen distinct crates (`webergency-auth`, `webergency-http`, etc.) creates cross-crate dependency matrices and lockstep release friction on crates.io.

### Key Decisions
- **KD1. Single Unified Crate with Feature Flags:** Provide all shared functionality within `webergency-stack-core` using Cargo features (`auth`, `http-server`, `http-client`, `cli`), avoiding multi-crate dependency sprawl. *(session-settled: user-directed — chosen over multi-crate repository: ensures zero dependency matrix drift while allowing small binaries to compile only what they use)*. Governs R1, R2, R3.
- **KD2. Lockstep Unified Versioning:** All sub-functionalities share a single SemVer version (`0.1.0`, etc.) released in lockstep to guarantee wire-level compatibility between client and server modules. *(session-settled: user-directed — chosen over independent sub-package versioning: guarantees type and signature consistency)*. Governs R4, R14.
- **KD3. Ed25519 Asymmetric Request Signing for Admin Control Planes:** Management APIs require signing a canonical payload (`METHOD\nPATH\nTIMESTAMP\nNONCE\nSHA256(BODY)`); the server stores only public keys. *(session-settled: user-approved — chosen over static tokens/HMAC: eliminates server credential leaks and provides non-repudiation)*. Governs R5, R6, R7, R8.
- **KD4. Dual-Channel Delivery Pipeline:** Distribute libraries publicly on `crates.io` with automated CI tag triggers, and package host-level binaries/daemons as single static executables across OS installers (`.deb`, `.rpm`, `.pkg.tar.zst`, `.sh`) via GitHub Releases. Governs R15, R16, R17.

<!-- ce-section: work-relationships -->
### How This Work Fits Together
This plan owns the core library definition, its feature modules, and the release delivery mechanism:
- **`webergency-stack-core` (Active Scope):** Defines `auth`, `http`, and `cli` modules, unit tests, and GitHub Actions publishing workflow.
- **`axon` Integration (Enables downstream):** Refactors `crates/axon-server` and `crates/axon-cli` to consume `webergency-stack-core` for `/admin/*` verification and signed HTTP client operations.
- **`aether` Integration (Enables downstream):** Refactors `aether-daemon` and `aether-cli` to adopt the same Ed25519 verification guard and signed HTTP client.
- **`webergency-utils` TypeScript SDK (Parallel/Downstream):** Implements matching canonical Ed25519 signing for Node.js, Bun, and Deno applications running inside Aether pods.

### Requirements

#### Crate Structure & Feature Flags
- R1. `webergency-stack-core` must compile as a single Cargo library package supporting `no_std` where feasible for cryptography.
- R2. The crate must expose modular Cargo features:
  - `auth`: Cryptographic keypair handling, canonical request signing, and verification.
  - `http-server`: Lightweight async HTTP server, router, and authentication middleware.
  - `http-client`: HTTP client with automated canonical Ed25519 request signing.
  - `cli`: Terminal UI helpers, status formatters, and standard command-line flags.
  - `full`: Convenience flag activating all features.
- R3. Compiling with `features = ["auth"]` must not pull in HTTP networking crates (`tokio`, `hyper`, or `axum`).
- R4. All modules must adhere to unified SemVer versions starting at `0.1.0`.

#### Ed25519 Cryptographic Authentication
- R5. The `auth` module must provide `Ed25519Keypair` for generating new random keypairs, loading from raw 32-byte seeds, and importing/exporting PKCS#8 and hex strings.
- R6. The client signer must generate a canonical signing string with exact format: `<METHOD>\n<PATH_AND_QUERY>\n<TIMESTAMP>\n<NONCE>\n<SHA256_HEX(BODY)>`.
- R7. Signed HTTP requests must carry authentication headers:
  - `X-Webergency-Key-Id`: Public key identifier or hex string.
  - `X-Webergency-Timestamp`: Unix epoch timestamp in seconds.
  - `X-Webergency-Nonce`: Unique cryptographic nonce.
  - `X-Webergency-Signature`: Base64- or Hex-encoded 64-byte Ed25519 signature.
- R8. The server-side `RequestVerifier` must reject requests if:
  - The timestamp deviates by more than `max_skew_secs` (default 60 seconds).
  - The `(Key-Id, Nonce)` pair has already been seen within the sliding replay window.
  - The `Key-Id` is not registered in the authorized `KeyRegistry`.
  - The cryptographic signature fails verification against the canonical string.

#### HTTP Server & Client Engine
- R9. The `http-server` module must provide an async HTTP server and router capable of handling routes, query parameters, CORS, and JSON payloads.
- R10. An `AuthGuard` middleware must be provided to protect routes with Ed25519 signature checks, with optional fallback to configured bearer tokens.
- R11. The `http-client` module must provide `SignedHttpClient` which automatically signs requests using a local `Ed25519Keypair` before dispatching.

#### CLI Primitives
- R12. The `cli` module must provide standardized diagnostic helpers: health check probing, JSON pretty-printing, and ASCII table formatters.
- R13. The `cli` module must provide a command to generate new Ed25519 keypairs (`keygen`) outputting public and private key files.

#### Delivery & Publishing Pipeline
- R14. `webergency-stack-core` must include open-source metadata in `Cargo.toml` (`license = "MIT OR Apache-2.0"`, `repository`, `documentation`, `readme`).
- R15. A GitHub Actions workflow must automatically run tests, lint checks (`clippy`), and execute `cargo publish` to `crates.io` upon pushing a git tag matching `v*`.
- R16. Downstream binary projects (`axon`, `aether`) must link `webergency-stack-core` via `{ version = "0.1.0", path = "../core" }` for local development, compiling into standalone static binaries.
- R17. Daemon and CLI packages must be built for native and cross-compiled targets (`amd64`, `arm64`) and packaged as `.deb`, `.rpm`, `.pkg.tar.zst`, and `.sh` installers on GitHub Releases.

### Key Flows
- F1. Keypair Generation & Registration
  - **Trigger:** Administrator provisions a new operator or service account.
  - **Actors:** Administrator, CLI (`webergency_stack_core::cli`).
  - **Steps:** Admin runs key generation; tool writes `admin.key` (private) and `admin.pub` (public); admin registers the public key hex into `axon.toml` or `aether.yml`.
  - **Covered by:** R5, R13
- F2. Signed Admin API Execution
  - **Trigger:** Operator or automated workflow executes an admin action (e.g. `axon queue create`).
  - **Actors:** Operator, `SignedHttpClient`, Server `AuthGuard`.
  - **Steps:** Client builds canonical payload, signs with Ed25519 private key, injects `X-Webergency-*` headers, and sends request; server verifies timestamp, replay cache, and signature against `KeyRegistry`; request is routed to the handler.
  - **Covered by:** R6, R7, R8, R10, R11
- F3. Public Crate Release & Consumption
  - **Trigger:** Maintainer pushes tag `v0.1.0`.
  - **Actors:** GitHub Actions, crates.io, Downstream Developers.
  - **Steps:** CI runs test matrix, packages crate, and publishes to crates.io; external services import `webergency-stack-core = "0.1.0"`.
  - **Covered by:** R14, R15, R16

### Acceptance Examples
- AE1. Minimalist Feature Compile:
  - **Given:** A client crate importing `webergency-stack-core` with `features = ["auth"]`.
  - **When:** `cargo build` is executed.
  - **Then:** The crate compiles without downloading or linking `tokio`, `axum`, or `crossterm`.
  - **Covers:** R2, R3
- AE2. Replay & Tamper Attack Rejection:
  - **Given:** An eavesdropper intercepts a valid signed HTTP admin request.
  - **When:** The eavesdropper replays the exact headers after 65 seconds, or alters one character in the JSON body.
  - **Then:** The server returns `401 Unauthorized` with either "Timestamp expired" or "Invalid signature".
  - **Covers:** R6, R7, R8, R10
- AE3. crates.io Dry-Run Verification:
  - **Given:** The `webergency-stack-core` package directory.
  - **When:** `cargo publish --dry-run` is executed.
  - **Then:** All files, license, and dependencies validate with zero errors.
  - **Covers:** R14, R15

### Scope Boundaries
- **In Scope:**
  - `webergency-stack-core` crate implementation with `auth`, `http`, and `cli` modules.
  - Unit tests verifying Ed25519 signing, timestamp skew, replay cache, and HTTP middleware.
  - GitHub Actions automated publishing workflow definition.
- **Out of Scope:**
  - Modifying internal consensus logic (Raft, WAL) in Axon or container namespaces in Aether.
  - Building multi-crate micro-repositories on crates.io.
  - Implementing high-throughput per-message Ed25519 streaming signing.

### Success Criteria
1. `cargo check` and `cargo test` pass across all feature permutations (`--no-default-features`, `--features auth`, `--features http-server`, `--features full`).
2. Verification tests confirm 100% rejection of expired timestamps, duplicated nonces, and tampered payloads.
3. Downstream consumption in `axon` compiles cleanly into single standalone binaries.
4. Crate package passes `cargo publish --dry-run` with complete open-source metadata.

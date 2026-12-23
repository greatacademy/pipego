# AGENTS.md

> English | [简体中文](AGENTS.zh-CN.md)

This file is the working guide for AI coding agents and contributors in the PipeGo repository. When rules here conflict with detailed design docs under `docs/`, the design docs are authoritative and this file should be updated accordingly.

| Document | Contents |
| :--- | :--- |
| [docs/architecture.md](docs/architecture.md) | Positioning, feasibility, Go + Rust hybrid architecture, tech stack, repo layout, dependency rules, roadmap |
| [docs/pi-harness.md](docs/pi-harness.md) | Pi Agent Harness integration (`pi/rpc`, `pi/embed`, `pi/durable`), Mode A/B orchestration, crash-recoverable approvals, CLI usage |
| [docs/pipecat-parity.md](docs/pipecat-parity.md) | Pipecat (`v1.19.0`) → PipeGo feature and test parity matrix |
| [docs/livekit-inspirations.md](docs/livekit-inspirations.md) | Production mechanisms and patterns inspired by LiveKit (`v1.14.1`) and LiveKit Agents (`livekit-agents@1.9.6`) |
| [docs/client-integration.md](docs/client-integration.md) | Official Pipecat SDKs (JS, React, React Native, iOS, Android, C++), LiveKit SDKs, Go `client`, and `/start` + RTVI protocols |

## Project Overview

PipeGo is a high-concurrency, low-latency Go framework and runtime for real-time voice and multimodal conversational AI agents, inspired by [Pipecat](https://github.com/pipecat-ai/pipecat) and built on a modern **Go + targeted Rust** stack.

## Environment & Common Commands

Tool versions are pinned in `mise.toml` (`go`, `node`, `pnpm`, `buf`, `golangci-lint`). Rust workspaces pin their own toolchain via `rust-toolchain.toml`.

```bash
mise install                                          # Install pinned toolchain
pnpm install                                          # Install Nx
pnpm nx run-many -t build test lint tidy-check        # Check all projects
pnpm nx affected -t build test lint tidy-check        # Check affected projects only
pnpm nx show projects                                 # List inferred projects
```

Every Go module works standalone without Nx: `go test -race ./frames/...` (root module) or `cd transports/webrtc && go test -race ./...` (optional submodules).

## Go Conventions

### Modules & Dependencies
- PipeGo uses an idiomatic Go root layout consolidated into **15 Go modules** (`go 1.27.5`):
  - **Root module** (`github.com/greatacademy/pipego`, zero `replace` directives): all lightweight core packages (`audio`, `bus`, `bus/pgmq`, `classifiers`, `eval`, `expressive`, `flows`, `frames`, `harness`, `harness/pi/rpc`, `llm`, `otel`, `pipeline`, `proto`, `rtvi`, `turns`, `worker`), all 11 `providers/*`, and lightweight transports (`transports/{avatar,daily,local,moq,websocket}`).
  - **14 optional/heavy submodules**: `bus/nats`, `bus/valkey`, `transports/webrtc`, `transports/whatsapp`, `transports/livekit`, `transports/sip`, `client`, `dsp`, `text`, `smartturn`, `harness/pi/durable`, `harness/pi/embed`, `cmd/pipego`, and `examples`.
- Submodule in-repo dependencies are declared **both** in `go.work` and in each submodule's `go.mod` (`require` + relative `replace`) so `GOWORK=off go mod tidy` works:
  ```bash
  go mod edit -require=github.com/greatacademy/pipego@v0.0.0 -replace=github.com/greatacademy/pipego=../..
  GOWORK=off go mod tidy
  ```
- Adding a submodule (only when isolating heavy dependencies or large embedded assets): create directory → `go mod init github.com/greatacademy/pipego/<dir>` → set `go 1.27.5` → add to `go.work`. Nx infers the project automatically from `go.mod`.
- Dependency direction in [docs/architecture.md §4](docs/architecture.md#4-repository-layout--dependency-direction) is enforced by `depguard` in `.golangci.yml`.

### Third-Party Dependencies & Zero CGO
- **No CGO in Go**: all Go modules build with `CGO_ENABLED=0`. Native DSP and lightweight ML inference live in Rust via `wazero` (embedded WASM), `purego` (dynamic `cdylib`), or sidecar processes.
- Prefer the standard library and `golang.org/x/*` when sufficient.
- Library packages import only the OpenTelemetry API, never `otel/sdk` or exporters; only `cmd/` and `examples/` wire SDKs and exporters.

### Code Style
- Formatting: `gofumpt` + `goimports` (local prefix `github.com/greatacademy/pipego`), enforced by `golangci-lint`.
- Logging: `log/slog` (`*Context` methods whenever a context is available); never `fmt.Print*`.
- Every blocking or I/O function takes `ctx context.Context` as its first parameter.
- Wrap errors with `fmt.Errorf("...: %w", err)` and inspect with `errors.Is` / `errors.As`.
- No mutable package-level state; inject dependencies via constructors and functional options.
- Prefer modern Go stdlib features: `iter.Seq`, `slices`, `maps`, `cmp`, `testing/synctest`, `testing.B.Loop`, and `net/http` routing patterns.
- Every package has a `doc.go` package comment; every exported identifier has a doc comment.

## Rust Conventions
- Rust is strictly reserved for SIMD audio DSP (`dsp/rust`), lightweight local ML inference (Silero VAD in `dsp/rust`, SmartTurn in `smartturn/rust`), shared cross-host text processing (`text/rust`), and optional native protocol bridges (`transports/moq/rust`, `transports/daily/rust`).
- Edition 2024; `cargo fmt --check` and `cargo clippy --locked --all-targets -- -D warnings` must pass; keep `unsafe` isolated to FFI/WASM ABI boundaries.

## Documentation
- Documentation under `docs/` is written in English first (`x.md`), accompanied by a Simplified Chinese reference (`x.zh-CN.md`), both starting with a language-switcher line. Update both in the same commit.
- Update [docs/pipecat-parity.md](docs/pipecat-parity.md) and [docs/pipecat-parity.zh-CN.md](docs/pipecat-parity.zh-CN.md) whenever a Pipecat feature or test suite is ported.

## Commits
- Use Conventional Commits (`feat(frames): ...`, `fix(pipeline): ...`, `docs: ...`); one logical change per commit.

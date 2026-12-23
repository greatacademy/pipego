# Pipego

> English | [简体中文](README.zh-CN.md)

An open-source, high-concurrency, low-latency Go framework and runtime for real-time voice and multimodal conversational AI agents — inspired by [Pipecat](https://github.com/pipecat-ai/pipecat) and built on a **Go (`CGO_ENABLED=0`) + targeted Rust** stack.

## Installation

```bash
# Core framework + all 11 AI providers + WebSocket/Daily/MoQ/Local/Avatar transports + harness/pi/rpc
go get github.com/greatacademy/pipego@v0.2.0

# Optional submodules (import only what you need)
go get github.com/greatacademy/pipego/transports/webrtc@v0.2.0
go get github.com/greatacademy/pipego/transports/livekit@v0.2.0
go get github.com/greatacademy/pipego/dsp@v0.2.0
go get github.com/greatacademy/pipego/smartturn@v0.2.0
go get github.com/greatacademy/pipego/harness/pi/embed@v0.2.0
go get github.com/greatacademy/pipego/harness/pi/durable@v0.2.0

# Install the CLI binary (zero CGO, includes embedded Silero VAD WASM, SmartTurn v3.2 QDQ ONNX & Pi harness)
go install github.com/greatacademy/pipego/cmd/pipego@v0.2.0
```

Prebuilt CLI archives (`linux/amd64`, `linux/arm64`, `darwin/arm64`, `windows/amd64`) and optional native Rust acceleration/protocol bridges (`pipego_smartturn`, `pipego_moq`, `pipego_daily` for Linux, macOS Apple Silicon, and Windows) are published on [GitHub Releases](https://github.com/greatacademy/pipego/releases).

The `pipego` CLI supports a layered home directory (`--home` > `PIPEGO_HOME` > `$XDG_CONFIG_HOME/pipego` > `~/.pipego`) for optional global defaults (`config.yaml`), auto-discovered local models/native libraries (`models/lib/`), opt-in recordings/uploads/eval reports (`--record`, `--uploads`, `--save-reports auto`), and built-in Pi agent harnesses (`pipego serve --harness pi-embed|pi-durable|pi-rpc`, `pipego agent login|auth|sessions|approvals|approve|deny|pi`). Run `pipego doctor` to inspect your local environment.

## Documentation

- [Architecture & Feasibility Blueprint](docs/architecture.md)
- [Pi Agent Harness Guide](docs/pi-harness.md)
- [Pipecat Feature & Test Parity](docs/pipecat-parity.md)
- [LiveKit & LiveKit Agents Inspirations](docs/livekit-inspirations.md)
- [Client Integration Guide](docs/client-integration.md)
- [Changelog](CHANGELOG.md)
- [Agent & Contributor Guide](AGENTS.md)

## Quick Start (Development)

```bash
mise install
pnpm install
pnpm nx run-many -t build test lint tidy-check buf-lint
```

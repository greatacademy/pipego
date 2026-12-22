# PipeGo

> English | [简体中文](README.zh-CN.md)

An open-source, high-concurrency, low-latency Go framework and runtime for real-time voice and multimodal conversational AI agents — inspired by [Pipecat](https://github.com/pipecat-ai/pipecat) and built on a **Go (`CGO_ENABLED=0`) + targeted Rust** stack.

## Documentation

- [Architecture & Feasibility Blueprint](docs/architecture.md)
- [Pipecat Feature & Test Parity](docs/pipecat-parity.md)
- [LiveKit & LiveKit Agents Inspirations](docs/livekit-inspirations.md)
- [Client Integration Guide](docs/client-integration.md)
- [Agent & Contributor Guide](AGENTS.md)

## Quick Start (Development)

```bash
mise install
pnpm install
pnpm nx run-many -t build test lint tidy-check buf-lint
```

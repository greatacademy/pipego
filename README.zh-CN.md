# Pipego

> [English](README.md) | 简体中文

面向实时语音与多模态对话式 AI Agent 的开源、高并发、低延迟 Go 框架与运行时——受 [Pipecat](https://github.com/pipecat-ai/pipecat) 启发，基于 **Go（`CGO_ENABLED=0`）+ 精准混用 Rust** 技术栈构建。

## 安装

```bash
# 核心框架 + 全部 11 家 AI 服务商 + WebSocket/Daily/MoQ/Local/Avatar 传输层 + harness/pi/rpc
go get github.com/greatacademy/pipego@v0.2.0

# 可选子模块（按需引入）
go get github.com/greatacademy/pipego/transports/webrtc@v0.2.0
go get github.com/greatacademy/pipego/transports/livekit@v0.2.0
go get github.com/greatacademy/pipego/dsp@v0.2.0
go get github.com/greatacademy/pipego/smartturn@v0.2.0
go get github.com/greatacademy/pipego/harness/pi/embed@v0.2.0
go get github.com/greatacademy/pipego/harness/pi/durable@v0.2.0

# 安装 CLI 二进制（零 CGO，内置 Silero VAD WASM、SmartTurn v3.2 QDQ ONNX 与 Pi Harness）
go install github.com/greatacademy/pipego/cmd/pipego@v0.2.0
```

预构建跨平台 CLI 压缩包（`linux/amd64`、`linux/arm64`、`darwin/arm64`、`windows/amd64`）以及可选原生 Rust 动态库桥接（`pipego_smartturn`、`pipego_moq`、`pipego_daily`，覆盖 Linux、macOS Apple Silicon 与 Windows）均发布在 [GitHub Releases](https://github.com/greatacademy/pipego/releases)。

`pipego` CLI 支持分层主目录（`--home` > `PIPEGO_HOME` > `$XDG_CONFIG_HOME/pipego` > `~/.pipego`），用于存放可选全局默认配置（`config.yaml`）、自动发现的本地模型与原生动态库（`models/lib/`）、按需开启的会话录制/上传/评测报告（`--record`、`--uploads`、`--save-reports auto`），以及内置 Pi Agent Harness（`pipego serve --harness pi-embed|pi-durable|pi-rpc`、`pipego agent login|auth|sessions|approvals|approve|deny|pi`）。运行 `pipego doctor` 可一键诊断本地环境。

## 文档

- [架构与可行性蓝图](docs/architecture.zh-CN.md)
- [Pi Agent Harness 使用与架构指南](docs/pi-harness.zh-CN.md)
- [Pipecat 功能与测试对照表](docs/pipecat-parity.zh-CN.md)
- [LiveKit 与 LiveKit Agents 借鉴设计](docs/livekit-inspirations.zh-CN.md)
- [客户端接入指南](docs/client-integration.zh-CN.md)
- [变更日志 (Changelog)](CHANGELOG.md)
- [AI 代理与开发者指南](AGENTS.zh-CN.md)

## 开发环境快速开始

```bash
mise install
pnpm install
pnpm nx run-many -t build test lint tidy-check buf-lint
```

# PipeGo

> [English](README.md) | 简体中文

面向实时语音与多模态对话式 AI Agent 的开源、高并发、低延迟 Go 框架与运行时——受 [Pipecat](https://github.com/pipecat-ai/pipecat) 启发，基于 **Go（`CGO_ENABLED=0`）+ 精准混用 Rust** 技术栈构建。

## 文档

- [架构与可行性蓝图](docs/architecture.zh-CN.md)
- [Pipecat 功能与测试对照表](docs/pipecat-parity.zh-CN.md)
- [LiveKit 与 LiveKit Agents 借鉴设计](docs/livekit-inspirations.zh-CN.md)
- [客户端接入指南](docs/client-integration.zh-CN.md)
- [AI 代理与开发者指南](AGENTS.zh-CN.md)

## 开发环境快速开始

```bash
mise install
pnpm install
pnpm nx run-many -t build test lint tidy-check buf-lint
```

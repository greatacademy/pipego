# AGENTS.md

> [English](AGENTS.md) | 简体中文

本文件是给 AI 编码代理及贡献者的 Pipego 仓库工作指南。如与 `docs/` 下的详细设计文档冲突，以设计文档为准，并同步更新本文件。

| 文档 | 内容 |
| :--- | :--- |
| [docs/architecture.zh-CN.md](docs/architecture.zh-CN.md) | 定位与原则、可行性分析、Go + Rust 混用架构、技术选型、目录结构、依赖规则与路线图 |
| [docs/pi-harness.zh-CN.md](docs/pi-harness.zh-CN.md) | Pi Agent Harness 集成指南（`pi/rpc`、`pi/embed`、`pi/durable`）、模式 A/B 编排、跨重启审批与 CLI 用法 |
| [docs/pipecat-parity.zh-CN.md](docs/pipecat-parity.zh-CN.md) | Pipecat（`v1.19.0`）→ Pipego 功能与测试对照矩阵 |
| [docs/livekit-inspirations.zh-CN.md](docs/livekit-inspirations.zh-CN.md) | 参考 LiveKit（`v1.14.1`）与 LiveKit Agents（`livekit-agents@1.9.6`）的架构与工程借鉴设计 |
| [docs/client-integration.zh-CN.md](docs/client-integration.zh-CN.md) | Pipecat 官方全平台 SDK（JS、React、React Native、iOS、Android、C++）、LiveKit SDK、Go `client` 与 `/start` + RTVI 接入指南 |

## 项目概览

Pipego 是面向实时语音与多模态对话式 AI Agent 的高并发、低延迟 Go 框架与运行时，受 [Pipecat](https://github.com/pipecat-ai/pipecat) 启发，采用现代 **Go + 精准混用 Rust** 的技术栈。

## 环境与常用命令

工具版本由 `mise.toml` 锁定（`go`、`node`、`pnpm`、`buf`、`golangci-lint`）；Rust 工作区通过 `rust-toolchain.toml` 锁定版本。

```bash
mise install                                          # 安装锁定版本的工具链
pnpm install                                          # 安装 Nx
pnpm nx run-many -t build test lint tidy-check        # 检查全部项目
pnpm nx affected -t build test lint tidy-check        # 仅检查受影响的项目
pnpm nx show projects                                 # 列出自动推断的项目
```

每个 Go 模块均可脱离 Nx 独立运行：`go test -race ./frames/...`（根模块）或 `cd transports/webrtc && go test -race ./...`（可选子模块）。

## Go 约定

### 模块与依赖
- Pipego 采用地道 Go 根目录布局，收敛为 **15 个 Go 模块**（`go` 版本统一为 `1.27.5`）：
  - **根模块**（`github.com/greatacademy/pipego`，零 `replace` 指令）：包含全部轻量核心包（`audio`、`bus`、`bus/pgmq`、`classifiers`、`eval`、`expressive`、`flows`、`frames`、`harness`、`harness/pi/rpc`、`llm`、`otel`、`pipeline`、`proto`、`rtvi`、`turns`、`worker`）、全部 11 个 `providers/*` 及轻量传输层（`transports/{avatar,daily,local,moq,websocket}`）。
  - **14 个可选/重型子模块**：`bus/nats`、`bus/valkey`、`transports/webrtc`、`transports/whatsapp`、`transports/livekit`、`transports/sip`、`client`、`dsp`、`text`、`smartturn`、`harness/pi/durable`、`harness/pi/embed`、`cmd/pipego` 与 `examples`。
- 子模块的仓库内依赖**同时**写入 `go.work` 和各自 `go.mod` 的 `require` + 相对路径 `replace`，确保 `GOWORK=off go mod tidy` 正常工作：
  ```bash
  go mod edit -require=github.com/greatacademy/pipego@v0.0.0 -replace=github.com/greatacademy/pipego=../..
  GOWORK=off go mod tidy
  ```
- 新增子模块（仅当需要隔离重型外部依赖或大体积内嵌资产时）：创建目录 → `go mod init github.com/greatacademy/pipego/<dir>` → 设置 `go 1.27.5` → 加入 `go.work`。Nx 会从 `go.mod` 自动推断项目。
- [docs/architecture.zh-CN.md §4](docs/architecture.zh-CN.md#4-仓库目录结构与依赖方向) 中的依赖方向由 `.golangci.yml` 中的 `depguard` 强制。

### 第三方依赖与零 CGO
- **Go 侧零 CGO**：所有 Go 模块均以 `CGO_ENABLED=0` 构建。原生音频 DSP 与轻量 ML 推理放在 Rust 中，经 `wazero`（内嵌 WASM）、`purego`（动态 `cdylib`）或 Sidecar 接入。
- 标准库或 `golang.org/x/*` 能满足的不引入第三方依赖。
- 库包仅导入 OpenTelemetry API，不导入 `otel/sdk` 或导出器；由 `cmd/` 与 `examples/` 统一装配。

### 代码风格
- 格式化：`gofumpt` + `goimports`（本地前缀 `github.com/greatacademy/pipego`），由 `golangci-lint` 检查。
- 日志：使用 `log/slog`（有上下文时用 `*Context` 版本），禁止 `fmt.Print*`。
- 阻塞或 I/O 函数首个参数为 `ctx context.Context`。
- 使用 `fmt.Errorf("...: %w", err)` 包装错误，用 `errors.Is` / `errors.As` 判断。
- 避免包级可变状态；通过构造函数与 Functional Options 注入依赖。
- 优先使用现代标准库特性：`iter.Seq`、`slices`、`maps`、`cmp`、`testing/synctest`、`testing.B.Loop` 与 `net/http` 路由模式。
- 每个包均提供 `doc.go` 包注释；所有导出标识符均有文档注释。

## Rust 约定
- Rust 仅用于 SIMD 音频 DSP（`dsp/rust`）、轻量本地 ML 推理（`dsp/rust` 中的 Silero VAD、`smartturn/rust` 中的 SmartTurn）、跨宿主共享文本处理（`text/rust`）及可选原生协议桥接（`transports/moq/rust`、`transports/daily/rust`）。
- Edition 2024；必须通过 `cargo fmt --check` 与 `cargo clippy --locked --all-targets -- -D warnings`；`unsafe` 仅限 FFI/WASM ABI 边界。

## 文档
- `docs/` 下文档以英文为主（`x.md`），并附简体中文参照（`x.zh-CN.md`），两者均以语言切换行开头，在同一提交中同步更新。
- 每移植一项 Pipecat 功能或测试用例，同步更新 [docs/pipecat-parity.md](docs/pipecat-parity.md) 与 [docs/pipecat-parity.zh-CN.md](docs/pipecat-parity.zh-CN.md)。

## 提交
- 使用 Conventional Commits（`feat(frames): ...`、`fix(pipeline): ...`、`docs: ...`）；每次提交只包含一个逻辑变更。

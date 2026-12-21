# PipeGo 架构蓝图

> [English](architecture.md) | 简体中文

> 相关文档：[功能与测试对照表](parity.zh-CN.md) · [AGENTS.zh-CN.md](../AGENTS.zh-CN.md)

> PipeGo 是面向实时语音与多模态对话式 AI Agent 的开源、高并发、低延迟 Go 框架与运行时。它受 [Pipecat](https://github.com/pipecat-ai/pipecat) 启发，参考 `tanvo` 的多模块工程规范，在现代 **Go（`CGO_ENABLED=0`）+ 精准混用 Rust** 技术栈上完整构建实时 Agent 运行时体系。

---

## 1. 定位与原则

### 1.1 目标
* **生产级实时高并发**：单节点支撑数百至上千路全双工音视频会话，具备可预测的 P99 延迟、极低 GC 抖动，彻底消除 GIL 竞争。
* **核心框架全量对齐**：完整实现现代实时语音/多模态 Agent 所需全部核心子系统——帧体系、双向优先级管道、过滤器、服务热切换、全套观测器、Worker、消息总线、注册表、Job RPC、音频 DSP/混音/录音/DTMF、轮次策略/静音/空闲控制、结构化对话流引擎（Flows）、流式文本/表达标签解析、RTVI、行为评测与 CLI/运行器。
* **Go 原生 SDK 体验**：完全采用地道 Go 惯用法（接口组合、Functional Options、`context.Context`、泛型）。
* **模块化按需引入**：每个核心库、传输层和 AI 服务商均为 `go.work` 下的独立 Go 模块，用户按需引入。
* **核心零 CGO（`CGO_ENABLED=0`）**：所有 Go 模块、网络传输层与云端服务商均以 `CGO_ENABLED=0` 构建。原生音频 DSP 与轻量推理隔离在 Rust 中，通过内嵌 WASM（`wazero`）、`purego` 或子进程接入。
* **契约先行**：跨 Worker 总线信封、Job RPC 与控制面 API 使用 Protobuf（`edition = "2023"`）+ `buf` + Connect；完整支持 RTVI 协议对接 Web/移动端客户端。
* **确定性并发测试**：全面使用 `go test -race` 与 `testing/synctest`，在覆盖核心并发语义的同时移植上游单元测试套件。

### 1.2 范围边界
* **AI 服务商**：内置黄金组合（OpenAI、Anthropic、Google Gemini、Deepgram、Cartesia、ElevenLabs）与清晰扩展接口；其余服务商按需在 `libs/providers/*` 下以独立模块扩展。
* **重型本地 ML**：大型模型（Whisper、Kokoro、Moondream、PyTorch/Transformers）不嵌入 Go 运行时，通过标准 HTTP/gRPC/WebSocket 对接外部推理服务。

### 1.3 工程原则
1. **自底向上**：先完成核心库及完备的 `-race` / `synctest` 测试，再向上构建传输层与应用层。
2. **Go 侧零 CGO**：所有 Go 模块严格保持 `CGO_ENABLED=0`。
3. **模块可独立测试**：`libs/`（含 `libs/transports/`、`libs/providers/`）、`apps/`、`tools/`、`examples/` 下每个模块均可脱离 Nx 直接 `go test -race ./...`。
4. **严格依赖方向**：由 `.golangci.yml` 中的 `depguard` 强制。核心 `libs/*` 不得导入 `libs/transports/*`、`libs/providers/*`、`apps/*` 或 `examples/*`；传输层与服务商互不导入。
5. **可观测性一等支持**：库仅依赖 OpenTelemetry API（`libs/otel`）与 `log/slog`；由 `apps/` 统一装配 SDK 与导出器。

---

## 2. 技术选型

| 维度 | 选型 | 说明 |
| :--- | :--- | :--- |
| **主语言** | **Go 1.27** | `iter.Seq`、`log/slog`、`testing/synctest`、`testing.B.Loop`、现代 `net/http` 路由 |
| **原生计算 / DSP** | **Rust（Edition 2024）** | SIMD 音频 DSP、纯 Rust Silero VAD、Whisper Log-Mel、流式文本与表达标签解析 |
| **WASM 运行时** | **`wazero`**（纯 Go） | 零 CGO 执行内嵌 Rust WASM 模块，支持 SIMD128 |
| **动态 FFI（可选）** | **`ebitengine/purego`** | 可选零 CGO 加载原生 `cdylib`（如硬件加速 ONNX Runtime） |
| **WebRTC** | **Pion WebRTC**（`pion/webrtc/v4`） | 纯 Go、工业级稳定、零 CGO |
| **LiveKit / SIP** | **`livekit/server-sdk-go/v2`**、**`emiago/sipgo`**、**`pion/rtp`** | 原生 Go 实时房间与 SIP/RTP 电话信令 |
| **WebSocket** | **`coder/websocket`** | 原生 `context.Context` 支持与并发写控制 |
| **契约与 RPC** | **Protobuf（`edition = "2023"`）+ `buf` + Connect** | 强类型总线信封、Job RPC 与控制面 API（`libs/proto`） |
| **分布式总线** | 进程内 `AsyncQueueBus`（默认）；**NATS（Core + JetStream）** 为主；**Valkey（`valkey-go`）** 为辅 | 位于 `WorkerBus` 接口之后，面向 K8s 弹性扩缩容与优雅排空设计 |
| **可观测性** | **OpenTelemetry API** + `log/slog` | 全链路语音延迟、TTFB、轮次追踪与打断指标 |
| **命令行与配置** | **Cobra** + **koanf** + YAML 场景 | 命令行参数、`PIPEGO_*` 环境变量、`pipego.toml` 与行为评测 |
| **工具链与仓库编排** | **`mise` + `Nx` + `golangci-lint v2`（含 `depguard`）** | 锁定工具版本、增量 `affected` CI、强制模块依赖边界 |

---

## 3. Go + Rust 混用架构

Go 掌控全部并发编排、网络传输、对话流与云端 I/O；Rust 严格收敛于窄接口计算内核：

| 模块 | 核心职责 | Crate / 模型 | 集成方式 |
| :--- | :--- | :--- | :--- |
| **`libs/dsp`** | 加窗 Sinc 重采样、RNNoise 降噪、纯 Rust Silero VAD v5（16kHz） | `rubato`、`nnnoiseless`、`prost`、`silero_vad.onnx`（~2.2 MB） | 内嵌 WASM（`//go:embed`）经 `wazero` 运行（`CGO_ENABLED=0`） |
| **`libs/text`** | 流式分句（缩写、小数、中英文标点）、Markdown 清洗、表达标签解析 | `serde`、`serde_json` | 内嵌 WASM 经 `wazero` 运行（Go），可选 `wasm-bindgen`（Web） |
| **`libs/smartturn`** | Whisper 80-bin Log-Mel 频谱提取、8 秒滑窗缓冲、SmartTurn v3 轮次预测 | `rustfft`、`smart-turn-v3.2-cpu.onnx`（~8.3 MB） | 内嵌 WASM 经 `wazero` 运行（或可选 `ort`/`purego` 原生加速） |
| **可选协议桥接** | 按需复用 Rust 音视频协议栈（`moq-rs`、`daily-core`） | `moq-rs`、`daily-core` | 独立 Rust Sidecar，经 UDS + Protobuf/Connect 通信 |

---

## 4. 仓库目录结构与依赖方向

每个 Go 模块路径为 `github.com/greatacademy/pipego/<dir>`，仓库内依赖同时写入 `go.work` 与模块内 `go.mod`（`require` + 相对路径 `replace`），保证 `GOWORK=off go mod tidy` 独立可用：

```text
pipego/
├── go.work  go.work.sum
├── mise.toml  nx.json  package.json  pnpm-workspace.yaml  .golangci.yml
├── .github/workflows/ci.yml        # Go + Rust + buf 完整 CI 流水线
├── deploy/                         # Dockerfile（CGO_ENABLED=0）与 K8s 部署清单
├── docs/                           # 英文为主（*.md），简体中文参照（*.zh-CN.md）
│
├── libs/                           # 所有可复用 SDK 模块
│   ├── proto/                      # [Go] Protobuf（edition 2023）、buf 配置与生成代码
│   ├── frames/                     # [Go] 封闭 Frame 接口、完整帧体系、AudioPool
│   ├── pipeline/                   # [Go] Processor、Pipeline、ParallelPipeline、过滤器、服务切换、全套观测器
│   ├── bus/                        # [Go] WorkerBus 端口、AsyncQueueBus、BridgeProcessor
│   │   ├── nats/                   # [Go] 分布式总线首选（NATS Core + JetStream，支持 K8s Drain）
│   │   └── valkey/                 # [Go] 分布式总线次选（Valkey Pub/Sub）
│   ├── worker/                     # [Go] BaseWorker、PipelineWorker、Registry、Job RPC、WorkerRunner
│   ├── audio/                      # [Go] PCM、G.711、WAV、DTMF 聚合、VADController、SpeechSegmentBuffer、AudioBufferProcessor、混音器
│   ├── dsp/                        # [Rust → WASM + Go 宿主] rubato、nnnoiseless、Silero VAD v5
│   ├── text/                       # [Rust → WASM + Go 宿主] 流式分句、Markdown、表达标签、SkipTags、PatternPair
│   ├── smartturn/                  # [Rust → WASM + Go 宿主] Whisper Log-Mel + SmartTurn v3 TurnAnalyzer
│   ├── turns/                      # [Go] 轮次起止策略、静音策略、UserIdleController、TurnController
│   ├── llm/                        # [Go] Context、ToolRegistry、用户/助手聚合器、ContextSummarizer
│   ├── flows/                      # [Go] 结构化多阶段对话流引擎（FlowManager 与 Node 状态机）
│   ├── rtvi/                       # [Go] RTVI 协议消息、Processor、Observer
│   ├── otel/                       # [Go] OpenTelemetry API-only 延迟/TTFB/打断观测器
│   ├── eval/                       # [Go] 行为评测框架（YAML 场景、断言裁判、JSONL 报告）
│   ├── transports/                 # 独立传输层 Go 模块
│   │   ├── websocket/              # coder/websocket + JSON/Twilio/Telnyx/Plivo 序列化器
│   │   ├── webrtc/                 # Pion WebRTC v4（音频轨 + DataChannel + HTTP SDP）
│   │   ├── livekit/                # LiveKit Go SDK v2（房间、音频轨、DataPacket、JWT）
│   │   └── sip/                    # sipgo + pion/rtp（SIP INVITE/SDP + G.711 PCMU RTP）
│   └── providers/                  # 独立 AI 服务商 Go 模块
│       ├── openai/                 # Chat Completions 流式 + 工具调用、TTS、Realtime WS
│       ├── anthropic/              # Claude Messages 流式 + 工具调用
│       ├── google/                 # Gemini SSE 流式 + Gemini Live WS
│       ├── deepgram/               # 流式 WS STT + Aura HTTP TTS
│       ├── cartesia/               # 低延迟 WS TTS
│       └── elevenlabs/             # Stream-input WS TTS
│
├── apps/
│   └── pipego/                     # [Go] CLI（version、init、基于 koanf 的 run、YAML eval）
│
├── tools/
│   ├── nx-go/                      # Nx Go 模块推断插件
│   └── nx-cargo/                   # Nx Cargo 工作区插件
│
└── examples/
    ├── voice-bot/                  # 端到端 WebSocket + WebRTC + Silero VAD + RTVI 语音机器人
    └── multi-worker/               # 多 Worker Job RPC 与 JobGroup 扇出示例
```

### 依赖规则（由 `depguard` 强制）
* `libs/frames` 仅依赖 Go 标准库（如需序列化可依赖 `libs/proto`）。
* 核心 `libs/*` 绝不导入 `libs/transports/*`、`libs/providers/*`、`apps/*` 或 `examples/*`。
* `libs/transports/*` 与 `libs/providers/*` 仅导入核心 `libs/*`（彼此之间互不导入）。
* 只有 `apps/*` 与 `examples/*` 装配具体传输层、服务商及 OpenTelemetry SDK/导出器。

---

## 5. 核心运行时架构

### 5.1 帧体系与内存池（`libs/frames`）
* 封闭 `Frame` 接口（`isFrame()`），分为 `SystemFrame`、`DataFrame` 与 `ControlFrame` 三类。
* 每帧携带 `Interruptible() bool`，并支持实例级 `SetInterruptible(bool)` 覆写（用于不可打断播报+转接等关键序列）。
* `AudioPool`（`sync.Pool`）在 20ms 音频热路径上复用 PCM16 缓冲。

### 5.2 管道、过滤器、热切换与观测器（`libs/pipeline`）
* 每个处理器维护高优（System）与普通（Data/Control）双队列；`InterruptionFrame` 原子清空可打断排队帧并取消 Turn 作用域后台协程（`GoTurn`）。
* 内置处理器：`FuncProcessor`、`FrameFilter`、`WakeCheckFilter`、`IdleFrameProcessor`、`FrameLogger`、`ServiceSwitcher`、`Pipeline` 与 `ParallelPipeline`。
* 内置观测器：`TurnTrackingObserver`、`UserBotLatencyObserver`、`ErrorObserver`、`FunctionCallObserver`、`SpeakingObserver`、`StartupTimingObserver` 与 `ServiceMetricsObserver`。

### 5.3 Worker、总线与通信分层（`libs/worker`、`libs/bus`、`libs/proto`）
* `PipelineWorker` 将 `Pipeline` 封装为可运行 Worker，由 `WorkerRunner` 统一管理优雅退出（`SIGINT`/`SIGTERM`）及 `AutoEnd` / 长驻服务模式。
* `WorkerRegistry` 跟踪活跃 Worker 并触发 `Watch` 就绪回调。
* `WorkerBus` 传输强类型控制信令、Job RPC（`CallJob`、`CallJobGroup` 流式回传）与语义帧：
  * **默认**：进程内 `AsyncQueueBus`（零外部依赖）。
  * **K8s 首选**：`libs/bus/nats`（NATS Core + JetStream，层级 Subject 路由，优雅 `Drain()`）。
  * **K8s 次选**：`libs/bus/valkey`（Valkey Pub/Sub）。
  * 20ms 高频原始 PCM 流走 WebRTC/LiveKit/RTP 或 Connect/gRPC 流，不走控制总线。

### 5.4 音频、轮次、对话流与文本（`libs/audio`、`libs/turns`、`libs/flows`、`libs/text`）
* `libs/audio`：PCM16/float32、G.711 μ-law/A-law、WAV、DTMF 生成与 `DTMFAggregator`、`SpeechSegmentBuffer`、`AudioBufferProcessor`（双路用户+Bot 录制与可插拔存储）、`AudioMixer` 与 `VADController`。
* `libs/turns`：可组合的 `UserTurnStartStrategy`（VAD、转写、唤醒词、最少词数）、`UserTurnStopStrategy`（VAD、语音超时、`TurnAnalyzer`）、`UserMuteStrategy`（始终静音、首轮静音、工具调用期间静音、等待首轮播报完成）与 `UserIdleController`。
* `libs/flows`：声明式多阶段对话状态机（`FlowManager`、`NodeConfig`、`PreActions`、`PostActions`、上下文切换策略、工具触发跳转）。
* `libs/text`：Rust WASM 流式分句、Markdown 清洗、表达标签解析，以及 Go 侧 `SkipTagsAggregator` 与 `PatternPairAggregator`。

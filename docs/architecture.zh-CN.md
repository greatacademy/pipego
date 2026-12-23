# PipeGo 架构蓝图

> [English](architecture.md) | 简体中文

> 相关文档：[Pipecat 功能与测试对照表](pipecat-parity.zh-CN.md) · [LiveKit 与 LiveKit Agents 借鉴设计](livekit-inspirations.zh-CN.md) · [客户端接入指南](client-integration.zh-CN.md) · [AGENTS.zh-CN.md](../AGENTS.zh-CN.md)

> PipeGo 是面向实时语音与多模态对话式 AI Agent 的开源、高并发、低延迟 Go 框架与运行时。它受 [Pipecat](https://github.com/pipecat-ai/pipecat) 启发，采用地道 Go 根目录布局，在现代 **Go（`CGO_ENABLED=0`）+ 精准混用 Rust** 技术栈上完整构建实时 Agent 运行时体系。

---

## 1. 定位与原则

### 1.1 目标
* **生产级实时高并发**：单节点支撑数百至上千路全双工音视频会话，具备可预测的 P99 延迟、极低 GC 抖动，彻底消除 GIL 竞争。
* **核心框架全量对齐**：完整实现现代实时语音/多模态 Agent 全部子系统——帧体系、双向优先级管道、时钟抽象、Producer/Consumer 旁路通道、文件存储、视频抽帧器、预测委托、门控语音信箱检测、SSRF/Origin/脱敏安全防护、过滤器、服务热切换、全套观测器、Worker、消息总线（进程内/NATS/Valkey/PostgreSQL PGMQ + UI 通道）、注册表、Job RPC、宽带编解码/DSP/混音/S3 与双轨流式录音/DTMF、分类器体系、表现力感知与情绪标签系统、轮次全套启停/静音/空闲/Eager 推测控制、上下文摘要与 TTS 缓存、结构化对话流引擎（Flows）、流式文本与 13 种 TTS 口语化转换、RTVI v1.0、自主 Persona 与音频注入行为评测以及分层配置 CLI/运行器。
* **Go 原生 SDK 体验**：完全采用地道 Go 惯用法（接口组合、Functional Options、`context.Context`、泛型）与简洁根目录导入路径（`github.com/greatacademy/pipego/pipeline`、`.../providers/openai`、`.../transports/webrtc`）。
* **务实的 14 模块划分**：轻量根模块（`github.com/greatacademy/pipego`）汇总全部核心包（含通用 `harness/` 编排层与零依赖 `harness/pig/rpc`）、11 个纯 HTTP/WS AI 服务商及轻量传输层，零 `replace` 指令；重型传输层（`webrtc`、`livekit`、`sip`、`whatsapp`）、分布式总线驱动（`nats`、`valkey`）、内嵌 WASM/ONNX 模块（`dsp`、`text`、`smartturn`）、进程内嵌入 PiG SDK（`harness/pig/embed`，独占独立应用 `AppHome` 管理）、Go 客户端（`client`）、CLI（`cmd/pipego`）及 `examples` 保持独立可选子模块。
* **核心零 CGO（`CGO_ENABLED=0`）**：所有 Go 模块、网络传输层与云端服务商均以 `CGO_ENABLED=0` 构建。原生音频 DSP、48kHz Opus 编解码、SmartTurn v3.2 神经网络推理及可选 MoQ/Daily 桥接通过内嵌 WASM（`wazero`）、纯 Go 量化 ONNX 引擎或 `ebitengine/purego` 动态 FFI 零 CGO 运行。
* **契约先行**：跨 Worker 总线信封、Job RPC 与控制面 API 使用 Protobuf（`edition = "2023"`）+ `buf` + Connect；完整支持 RTVI v1.0 协议对接 Web/移动端客户端。
* **确定性并发测试**：全面覆盖 `go test -race`、`SimulatedClock` 与 `pipeline.Harness` 实时并发测试。

### 1.2 范围边界
* **AI 服务商**：内置完整一线服务商矩阵——OpenAI（Chat、Responses API、Whisper STT、ImageGen、分句 TTS、Realtime WS）、Anthropic、Google（Gemini SSE + 多模态 Gemini Live WS）、AWS（零 SDK SigV4 Bedrock Converse、Polly TTS、Transcribe STT）、Deepgram、Cartesia、ElevenLabs、Azure（TTS、STT、Azure AI Foundry Voice Live 实时语音 WS）、AssemblyAI、扩展语音厂商（`speechextra`：Gladia、Soniox、Speechmatics、Fish Audio、MiniMax、Rime）以及 15 家 OpenAI 兼容预设（`openaicompat`）。
* **重型本地 ML**：超大参数本地模型（vLLM、Ollama、本地 Whisper 服务）不嵌入 Go 运行时，通过标准 HTTP/gRPC/WebSocket 对接。

### 1.3 工程原则
1. **自底向上**：先完成核心包及完备的 `-race` 测试，再向上构建传输层与应用层。
2. **Go 侧零 CGO**：所有 Go 模块严格保持 `CGO_ENABLED=0`。
3. **模块可独立测试**：14 个 Go 模块均可独立执行 `GOWORK=off go test -race ./...` 与 `GOWORK=off go mod tidy -diff`。
4. **严格依赖方向**：由 `.golangci.yml` 中的 `depguard` 强制。核心包不得导入 `transports/*`、`providers/*`、`cmd/*` 或 `examples/*`；传输层与服务商互不导入。
5. **可观测性一等支持**：库仅依赖 OpenTelemetry API（`otel`）与 `log/slog`；由 `cmd/` 与 `examples/` 统一装配 SDK 与导出器。

---

## 2. 技术选型

| 维度 | 选型 | 说明 |
| :--- | :--- | :--- |
| **主语言** | **Go 1.27.5** | `iter.Seq`、`log/slog`、`testing/synctest`、`testing.B.Loop`、现代 `net/http` 路由 |
| **原生计算 / DSP** | **Rust（Edition 2024）** + **纯 Go ONNX** | SIMD 音频 DSP、8kHz + 16kHz Silero VAD v5、Whisper Log-Mel、QDQ ONNX SmartTurn v3.2 |
| **WASM 运行时** | **`wazero`**（纯 Go） | 零 CGO 执行内嵌 Rust WASM 模块，支持 SIMD128 |
| **动态 FFI（可选）** | **`ebitengine/purego`** | 零 CGO 动态加载 `libopus`（48kHz Opus）、`libpipego_smartturn`（`ort` 原生加速）、`libpipego_moq`（`moq-net` + `hang` + `moq-tokio`）与 `libpipego_daily`（运行时 `libdaily_core` WebRTC 桥接） |
| **WebRTC / SRTP** | **Pion WebRTC v4** + **`pion/srtp/v3`** | 纯 Go WebRTC（Opus/G.722/PCMA/PCMU + VP8 视频 + Trickle ICE）与 SDES SRTP 加密 |
| **LiveKit / SIP / Daily / MoQ / WhatsApp / 数字人** | **`livekit/server-sdk-go/v2`**、**`emiago/sipgo`**、**`pion/rtp`**、Daily、MoQ、Meta Graph、Tavus/HeyGen/LemonSlice | 原生 Go 实时音视频房间、SIP/SRTP Digest 鉴权电话、QUIC 媒体流、WhatsApp 语音通话与实时口型同步数字人 |
| **WebSocket** | **`coder/websocket`** | 原生 `context.Context` 支持与 8 家云电话序列化器（Twilio、Telnyx、Plivo、Vonage、Genesys、Exotel、Jambonz、Amazon Connect） |
| **契约与 RPC** | **Protobuf（`edition = "2023"`）+ `buf` + Connect** | 强类型总线信封、Job RPC、UI 消息载荷与控制面 API（`proto/`） |
| **分布式总线** | `AsyncQueueBus`（默认）；**NATS（Core + JetStream）**；**Valkey（`valkey-go`）**；**PostgreSQL PGMQ（`bus/pgmq`）** | 统一 `WorkerBus` 抽象，支持可见性超时重试、UI 消息通道与 K8s 优雅排空 |
| **可观测性** | **OpenTelemetry API** + `log/slog` 观测器 | 全链路语音延迟、TTFB、轮次追踪、打断指标与结构化 LLM/STT/Metrics/Debug 日志观测器 |
| **命令行与配置** | **Cobra** + YAML/TOML/JSON/`PIPEGO_*` 分层配置 | `pipego init`、`pipego run`、`pipego serve`、`pipego eval`、`pipego list`、`pipego doctor`、`pipego version` |
| **工具链与仓库编排** | **`mise` + `Nx` + `golangci-lint v2`（含 `depguard`）** | 锁定工具版本、增量 `affected` CI、强制模块依赖边界 |

---

## 3. Go + Rust 混用架构

Go 掌控全部并发编排、网络传输、对话流与云端 I/O；每个混用目录均采用 Go 位于包根目录、Rust Crate 位于 `rust/` 子目录的统一布局：

| 模块 | 核心职责 | Crate / 模型 | 集成方式 |
| :--- | :--- | :--- | :--- |
| **`dsp/`** + **`dsp/rust/`** | 加窗 Sinc 重采样、RNNoise 降噪（含非 48kHz 自动重采样）、Silero VAD v5（原生 8kHz + 16kHz WASM + 任意采样率重采样） | `rubato`、`nnnoiseless`、`prost`、`silero_vad.onnx`（~2.2 MB） | 内嵌 WASM（`//go:embed`）经 `wazero` 运行 + 原生 8kHz ONNX 分支（`CGO_ENABLED=0`） |
| **`text/`** + **`text/rust/`** | 流式分句（缩写、小数、中英文标点）、Markdown 清洗、表达标签解析与 13 种 TTS 口语化文本转换 | `serde`、`serde_json` | 内嵌 WASM 经 `wazero` 运行 + 纯 Go 口语化转换链 |
| **`smartturn/`** + **`smartturn/rust/`** | Whisper 80-bin Slaney Log-Mel 频谱提取、8 秒滑窗缓冲、SmartTurn v3.2 轮次结束预测及远程 HTTP 分析器 | `rustfft`、`smart-turn-v3.2-cpu.onnx`（~8.3 MB） | 纯 Go QDQ ONNX 神经网络推理引擎（全平台 `CGO_ENABLED=0`）+ 可选 `ort`/`purego` 原生加速 |
| **`transports/moq/`** + **`transports/moq/rust/`** | 标准 MoQ-Lite / IETF MoQ + Hang 协议桥接（`catalog.json`、`audio/data`、`transcript.json.z` `Mode::Stream`、`seq`/`epoch` 去重水位线），直连官方 `@pipecat-ai/moq-transport` | `moq-net`、`hang`、`moq-tokio`、`tokio` | 零 CGO `ebitengine/purego` 动态库（`libpipego_moq.{dylib,so}`），由 `moq.NewNativeTransport` 加载 |
| **`transports/daily/`** + **`transports/daily/rust/`** | 运行时 `libdaily_core` WebRTC 房间桥接（自定义会话级音视频轨、参与者音频/视频渲染器、RTVI `app-message`、云端转写、录制、SIP dial-in/out 与 DTMF），与官方 Pipecat `DailyTransport` 互通 | `libloading`、`serde_json`（运行时加载 `daily-co/daily-core-sdk` 的 `libdaily_core`） | 零 CGO `ebitengine/purego` 动态库（`libpipego_daily.{dylib,so}`），由 `daily.NewNativeTransport` 加载 |

---

## 4. 仓库目录结构与依赖方向

PipeGo 在 `go.work` 中组织 14 个 Go 模块——1 个轻量根模块（`github.com/greatacademy/pipego`）+ 13 个隔离的可选子模块（`[子模块]`）：

```text
pipego/
├── LICENSE  go.mod  go.work        # [根模块] github.com/greatacademy/pipego
├── mise.toml  nx.json  package.json  pnpm-workspace.yaml  .golangci.yml
├── .github/workflows/ci.yml        # Go + Rust + 原生 cdylib + buf 完整 CI 流水线
├── deploy/                         # Dockerfile（CGO_ENABLED=0）与 K8s 部署清单
├── docs/                           # 英文为主（*.md），简体中文参照（*.zh-CN.md）
│
├── proto/                          # [根模块] Protobuf（edition 2023）、buf 配置与生成代码
├── frames/                         # [根模块] 封闭 Frame 接口、多模态/感知/VAD/IVR 帧体系、AudioPool
├── pipeline/                       # [根模块] Pipeline、BaseOutputTransport 节拍器、时钟、Producer/Consumer、FileStorage、视频抽帧、预测委托、门控语音信箱、安全组件与观测器
├── bus/                            # [根模块] WorkerBus、AsyncQueueBus、BridgeProcessor、UIChannel
│   ├── pgmq/                       # [根模块] 基于 PostgreSQL PGMQ 的持久化分布式总线
│   ├── nats/                       # [子模块] 分布式总线首选（NATS Core + JetStream，支持 K8s Drain）
│   └── valkey/                     # [子模块] 分布式总线次选（Valkey Pub/Sub）
├── worker/                         # [根模块] BaseWorker、PipelineWorker、Registry、Job RPC、WorkerRunner
├── audio/                          # [根模块] Opus (purego)、G.722、G.711 A/μ-law、音量与 AudioFilter、S3 SigV4 与双轨流式录音、DTMF、VADController
├── classifiers/                    # [根模块] LLM、Tone、Voice 及 7 种外部轮次/响应决策分类器
├── expressive/                     # [根模块] PerceptionStore、Voice/Tone/Perception 读取器、策略与 ToneTaggerProcessor
├── turns/                          # [根模块] 全套启停/静音策略、SpeculationGate、EmptyUserTurnProcessor、TurnController
├── llm/                            # [根模块] Context、ContextSummarizer、词级已播时长打断截断、多模态视觉/生图、Streamable HTTP + Stdio MCP、目标 IVR、FIFO BaseTTS 与 TTSCache
├── flows/                          # [根模块] 节点局部/全局工具管理、PostActions、ActionFunction 与动态节点流引擎
├── rtvi/                           # [根模块] RTVI v1.0 全量协议消息、Processor 与 Observer
├── otel/                           # [根模块] OpenTelemetry API-only 延迟/TTFB/打断观测器
├── eval/                           # [根模块] YAML 场景、LLM 裁判、自主 Persona 多轮仿真、音频注入评测与 EventMatcher
├── harness/                        # [根模块] 通用 Agent Harness 接口、模式 A 内联处理器、模式 B 异步 Worker、RTVI `agent.*` 桥接
│   └── pig/
│       ├── rpc/                    # [根模块] PiG/Pi 1.9.0 JSONL RPC 驱动（stdio + `--listen` Unix Socket，零外部依赖）
│       ├── durable/                # [子模块] 进程内嵌入 PiG Durable（`github.com/Pi-in-Go/PiG/durable`，纯 Go SQLite/JSONL/Memory、跨重启审批门控与信号唤醒）
│       └── embed/                  # [子模块] 进程内嵌入 PiG（`github.com/Pi-in-Go/PiG/coding`）Go SDK（独立应用 AppHome、共享 ModelRuntime 与 UIContext 桥接）
│
├── dsp/                            # [子模块 + dsp/rust/] rubato、nnnoiseless、8kHz/16kHz Silero VAD v5（WASM）
├── text/                           # [子模块 + text/rust/] 流式分句、表达标签与 13 种 TTS 口语转换（WASM）
├── smartturn/                      # [子模块 + smartturn/rust/] Whisper Log-Mel + SmartTurn v3.2 + HTTPAnalyzer
├── client/                         # [子模块] Go RTVI + WebRTC/WebSocket 客户端 SDK
│
├── transports/
│   ├── websocket/                  # [根模块] coder/websocket + RTVI/JSON + Pipecat Protobuf + 8 家电话序列化器
│   ├── local/                      # [根模块] 内存流 + 零 CGO 系统麦克风/扬声器实时会话
│   ├── daily/                      # [根模块 + daily/rust/] Daily.co REST 客户端 + 真实 Daily 房间 WebRTC 桥接（`libdaily_core`，经由 `purego`）
│   ├── moq/                        # [根模块 + moq/rust/] MoQ 流式对象封装 + 标准 MoQ-Lite / Hang Rust 桥接（`moq-net` + `hang`，经由 `purego`）
│   ├── avatar/                     # [根模块] 实时口型同步数字人处理器（Tavus、HeyGen、LemonSlice）
│   ├── webrtc/                     # [子模块] Pion WebRTC v4（Opus/G.722/PCMA/PCMU + 视频轨 + Trickle ICE + DataChannel + 调试面板）
│   ├── whatsapp/                   # [子模块] Meta WhatsApp Business Calling Webhook、HMAC 验签、Graph API 与 WebRTC 桥接
│   ├── livekit/                    # [子模块] LiveKit Go SDK v2（宽带音频、视频轨、实时节拍输出）
│   └── sip/                        # [子模块] sipgo + pion/rtp + pion/srtp/v3（G.722/PCMA/PCMU、SDES SRTP、Digest REGISTER、外呼 INVITE、RFC2833）
│
├── providers/                      # [根模块] 全部 11 个纯 HTTP/WS AI 服务商包
│   ├── openai/                     # Chat 流式 + Responses API（/v1/responses）+ 工具、Whisper STT、ImageGen、分句 TTS、Realtime WS
│   ├── anthropic/                  # Claude Messages 流式 + 工具调用
│   ├── google/                     # Gemini SSE 流式 + 多模态 Gemini Live WS（含工具循环与重连）
│   ├── aws/                        # 零 SDK SigV4 Bedrock Converse LLM、Polly TTS 与 Transcribe STT
│   ├── deepgram/                   # 流式 WS STT + Aura TTS
│   ├── cartesia/                   # 低延迟 WS TTS（原生词级时间戳）
│   ├── elevenlabs/                 # Stream-input WS TTS（字符到词级对齐时间戳）
│   ├── azure/                      # Azure Speech REST SSML TTS、会话 WAV STT 与 Azure AI Foundry Voice Live 实时语音 WS
│   ├── assemblyai/                 # 流式 WS STT
│   ├── speechextra/                # Gladia、Soniox、Speechmatics STT 与 Fish Audio、MiniMax、Rime TTS
│   └── openaicompat/               # 15 家 OpenAI 兼容预设（Groq + GroqWhisper、DeepSeek、Ollama、OpenRouter、xAI、Mistral、Together、Cerebras、Fireworks、Qwen、SambaNova、Perplexity、Nebius、Novita、Baseten）
│
├── cmd/
│   └── pipego/                     # [子模块] CLI（init、run、serve、eval、list、doctor、version）
│
├── tools/
│   ├── nx-go/                      # Nx Go 模块推断插件
│   └── nx-cargo/                   # Nx Cargo 工作区插件
│
└── examples/                       # [子模块] 20 个可运行端到端示例项目
```

### 依赖规则（由 `depguard` 强制）
* `frames/` 仅依赖 Go 标准库与 `proto/`。
* 核心包绝不导入 `transports/*`、`providers/*`、`cmd/*` 或 `examples/*`。
* `transports/*` 与 `providers/*` 彼此互不导入，且不导入 `cmd/*` 或 `examples/*`。
* 只有 `cmd/*` 与 `examples/*` 装配具体传输层、服务商及 OpenTelemetry SDK/导出器。

---

## 5. 核心运行时架构

### 5.1 实时输出节拍器与词级打断上下文截断
* 所有实时传输层（`webrtc`、`livekit`、`sip`、`daily`、`moq`）均基于 `pipeline.BaseOutputTransport` 以 20ms 节拍发送音频，精确统计真实已播放时长 `PlayedDuration()`，在真实播放边界发出 `BotStartedSpeakingFrame` / `BotStoppedSpeakingFrame`，并在收到 `InterruptionFrame` 时原子清空未播放音频队列。
* TTS 服务（`BaseTTSService`、Cartesia、ElevenLabs、OpenAI、Polly、Fish/MiniMax/Rime）输出 `TTSWordTimestampsFrame`；`llm.AssistantAggregator`（`WithPlayedDurationSource`）在用户打断时将 `llm.Context` 中的助手历史精准截断至用户实际听到的最后一个词。

### 5.2 分类器、表现力语音与推测式轮次管理
* `classifiers/` 提供声学特征（`VoiceClassifier`）、语义语气（`ToneClassifier`）、`LLMClassifier` 及 7 种外部决策端点；`expressive/` 在 `PerceptionStore` 中维护实时副语言感知状态，并通过 `ToneTaggerProcessor` 执行带轮次冷却的表现力标签注入与安全过滤。
* `turns/` 协同 `VADController`（支持 IVR 导航期间通过 `VADParamsUpdateFrame` 动态调整静音窗口）、SmartTurn v3.2、`EagerUserTurnStopStrategy` + 带内 `SpeculationGate` 推测缓冲、`LLMTurnCompletionStopStrategy`、`WakePhraseStartStrategy` 与 `EmptyUserTurnProcessor`。

### 5.3 CLI 主目录（`$PIPEGO_HOME`）、嵌入式 Agent Harness 与分层配置
* 主目录机制严格限定于 `cmd/pipego`（核心库包绝不隐式读取全局主目录），解析优先级为：`--home <path>` > `PIPEGO_HOME` > `$XDG_CONFIG_HOME/pipego` > `~/.pipego`。
* `$PIPEGO_HOME` 下目录均采用**按需懒创建**（`0700` 权限）；只读命令（`version`、`list`、`eval smoke`、`agent sessions`）绝不创建目录，`pipego doctor` 则会将解包的 SmartTurn 原生缓存写入 `$PIPEGO_HOME/cache/native` 而非系统级缓存目录。
* 五桶目录布局：
  * `config.{yaml,yml,toml,json}` — 全局非密钥默认 `BotConfig`，分层合并优先级为：`内置默认 < 全局配置 < 项目配置（--config） < PIPEGO_* 环境变量 < CLI 参数`（可通过 `--no-global-config` 或 `PIPEGO_NO_GLOBAL_CONFIG=1` 跳过全局配置）。
  * `models/` 与 `models/lib/` — 自动发现本地 ONNX 权重（`smart-turn-v3.2-cpu.onnx`）及可选原生动态库（`libpipego_smartturn`、`libpipego_moq`、`libpipego_daily`、`libdaily_core`），并由 `pipego doctor` 输出诊断状态。
  * `cache/` — 可安全重建的运行时缓存（如解包的 SmartTurn 原生库）。
  * `data/{recordings,uploads,evals}/` — 默认关闭的隐私安全持久化目录，仅在显式开启 `--record` / `record_dir: auto`、`--uploads` / `uploads_dir: auto` 或 `pipego eval run --save-reports auto` 时启用。
  * `agent/`、`agent/sessions/` 与 `agent/durable/` — 供 `pig-embed` 与 `pig-durable` 共享的嵌入式 PiG 目录（`auth.json`、`models.json`、`sessions/` 及纯 Go SQLite/JSONL 持久库 `durable/state.db`）。可通过 `pipego serve --harness pig-embed|pig-durable|pig-rpc` 以 `inline`（模式 A）或 `worker`（模式 B）运行，并通过 `pipego agent login|logout|auth|sessions|approvals|approve|deny|pig` 管理凭证、会话、跨重启审批或透传完整 PiG CLI。

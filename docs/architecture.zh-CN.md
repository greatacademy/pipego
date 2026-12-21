# PipeGo 架构与可行性蓝图

> [English](architecture.md) | 简体中文

> PipeGo 是一个面向实时语音与多模态对话式 AI Agent 的开源、高并发、低延迟 Go 框架与运行时。它受 [Pipecat](https://github.com/pipecat-ai/pipecat) 启发，参考 `tanvo` 的多模块工程体系，在现代 **Go + 精准混用 Rust** 的技术栈上重新构建基于帧（Frame）的管道、Worker、消息总线与实时传输架构。

---

## 1. 定位与原则

### 1.1 目标
* **生产级实时高并发**：单节点支撑数百至上千路全双工音视频会话，具备可预测的 P99 延迟、极低的 GC 抖动，彻底告别 GIL 竞争。
* **Go 原生 SDK 体验**：PipeGo 首先是一个符合 Go 惯用法的语音/多模态 Bot 开发框架（接口组合、Functional Options、`context.Context`、泛型），而非对 Python Mixin 与装饰器的机械翻译。
* **模块化按需引入**：每个核心库、传输层和 AI 服务商都是 `go.work` 工作区内的独立 Go 模块，用户只引入自己实际需要的传输层与服务商。
* **核心零 CGO（`CGO_ENABLED=0`）**：所有 Go 模块、网络传输层与云端服务商均以 `CGO_ENABLED=0` 构建，保证极速交叉编译与单二进制交付。音频 DSP 与轻量本地推理隔离在 Rust 中，通过内嵌 WASM（`wazero`）、`purego` 或子进程接入。
* **契约先行**：跨 Worker RPC 与外部控制面使用 Protobuf（edition 2023）+ Connect；完整兼容 RTVI 协议以对接 Web/移动端客户端。
* **确定性并发测试**：一等支持 `go test -race` 与 `testing/synctest`，对打断（Interruption）、超时、轮次切换与帧顺序进行确定性验证。

### 1.2 非目标
* **与 Pipecat 全部 76+ 服务商 1:1 对齐**：PipeGo 优先抽象通用协议并覆盖头部主流服务商，不盲目复刻所有小众或历史遗留集成。
* **在 Go 进程内运行 Python ML / PyTorch**：重型本地模型（Whisper、Kokoro、Moondream、FunASR、Transformers、LangChain）不内置于 Go 运行时，而是通过标准 HTTP/gRPC/WebSocket 协议对接外部推理服务（如 `whisper.cpp`、vLLM 或独立推理 Sidecar）。
* **与 Pipecat 保持 API 级兼容**：凡是 Pipecat 沿用 Python 特有习惯或历史包袱的设计，PipeGo 均采用当下最地道的 Go 方案。

### 1.3 工程原则
1. **自底向上**：先完成纯核心库（`frames`、`pipeline`、`worker`、`bus`、`audio`、`turns`）及完备的 `synctest` / `-race` 测试，再在其上装配传输层与服务商。
2. **Go 侧零 CGO**：所有 Go 模块严格 `CGO_ENABLED=0`；SIMD 音频处理与本地推理交给 Rust，经 `wazero`（WASM）、`purego`（动态加载 `cdylib`）或 Sidecar 接入。
3. **模块可独立使用**：`libs/`（含 `libs/transports/` 与 `libs/providers/`）、`apps/`、`tools/` 与 `examples/` 下的每个 Go 模块都能脱离 Nx 直接 `go test ./...`；Nx 仅负责编排与缓存。
4. **严格依赖方向**：由 `.golangci.yml` 中的 `depguard` 强制。核心 `libs/*` 不得依赖 `libs/transports/*` 或 `libs/providers/*`；`libs/providers/*` 与 `libs/transports/*` 仅依赖核心 `libs/*`。
5. **可观测性一等支持**：内置 OpenTelemetry（Trace、Metrics）与 `log/slog`，精准量化全链路语音延迟（VAD → STT → LLM TTFT → TTS TTFB → Audio Out）。

---

## 2. 可行性与优劣势分析

### 2.1 按子系统的可行性拆解（对照 Pipecat）

Pipecat 代码库共约 25.7 万行 Python（829 个文件），其中 `services/` 占约 11.1 万行（76 个服务商），`transports/` 占约 2.6 万行。核心引擎（`frames`、`pipeline`、`workers`、`bus`、`registry`、`observers`、`turns`）约 3.5–5 万行，与 Go 的并发模型高度契合。

| 子系统 | 上游规模 | PipeGo 可行性 | 说明与策略 |
| :--- | :--- | :--- | :--- |
| **核心引擎**（`frames`, `pipeline`, `workers`, `bus`, `registry`, `observers`） | ~3.4 万行 | **极高** | Go 的 goroutine、channel、`context.Context` 与 `sync.Pool` 天然契合双向帧管道、高优系统帧插队与打断取消广播。 |
| **网络传输与序列化**（`webrtc`, `livekit`, `websocket`, `sip`, 电话网关） | ~3.0 万行 | **极高** | **Pion WebRTC**（纯 Go）、**LiveKit Go SDK**（LiveKit 本身由 Go 编写）、`coder/websocket` 与 `sipgo` 体验远超 Python（`aiortc`/PyAV）。*例外*：Daily 无官方 Go SDK（底层 `daily-core` 为 Rust）。 |
| **云端 AI 服务商**（STT / TTS / LLM / Realtime） | ~11.1 万行（76 家） | **高（需控范围）** | 90%+ 云端服务基于 HTTP/SSE、WebSocket 或 gRPC。OpenAI、Anthropic、Google GenAI、AWS Bedrock 均有官方 Go SDK；流式 STT/TTS（Deepgram、Cartesia、ElevenLabs）用轻量 WS 客户端即可高效实现。 |
| **音频 DSP 与本地 VAD / Turn 检测**（`audio`, `turns`） | ~1.4 万行 | **中等（Rust 补齐）** | PCM、WAV、G.711（μ-law/A-law）、DTMF 纯 Go 极易实现；高质量重采样、RNNoise、响度、Silero VAD 与 SmartTurn v3 依赖 DSP/ONNX，通过 Rust（`wazero` WASM / `purego`）优雅解决。 |
| **重型本地 ML**（Whisper, Kokoro, PyTorch） | 可选依赖 | **低（非目标）** | 通过标准 HTTP/gRPC 协议对接外部推理服务。 |
| **RTVI / Flows / Evals / CLI** | ~2.0 万行 | **极高** | 单二进制 CLI + 并发行为评测引擎 + Protobuf/JSON RTVI 协议实现。 |

### 2.2 Go 重写的优势

1. **单机并发密度提升 5x–20x，内存占用大幅下降**：无 GIL 与 Python 对象头开销，音频缓冲可通过 `sync.Pool` 复用。
2. **实时延迟（P99）更稳定**：Go 的 M:N 调度器避免 JSON 解析、重采样、VAD 等计算阻塞音频调度循环，消除单线程 `asyncio` 管道的典型抖动源。
3. **WebRTC 与音视频生态优势明显**：纯 Go 的 Pion WebRTC 与原生 LiveKit Go SDK 彻底规避 FFmpeg/PyAV 的编译和运维痛点。
4. **毫秒级冷启动与单二进制交付**：极度契合语音 Agent 在 Kubernetes / Serverless 环境下的快速弹性扩缩容（数十 MB 二进制 vs 1–3 GB Python 镜像）。
5. **编译期安全与并发验证能力强**：静态类型、`-race` 竞态检测器与 `testing/synctest` 能在单元测试阶段暴露复杂打断状态机中的竞态与泄漏。

### 2.3 劣势与风险

1. **AI 开发者社区基数偏小**：绝大多数 AI 算法与原型开发集中在 Python；Go 的核心受众偏向后端、基础设施与实时通信团队。
2. **框架 DSL 表达力偏显式**：Python 的装饰器（`@tool`、`@job`、`@event_handler`）、Mixin 和 `**kwargs` 需用 Go 惯用法（Functional Options、接口、泛型、代码生成）重构，避免样板代码过多。
3. **缺乏原生 Sum Type 处理 100+ 种 Frame**：通过封闭接口（私有标记方法 `isFrame()`）+ `type switch` + 静态检查（`exhaustive`）模拟。
4. **部分专有/C++ SDK 缺失**：Daily（`daily-core`）和商业降噪滤镜（Krisp、Koala）缺少官方 Go SDK。
5. **上游演进速度快**：盲目追求 1:1 追赶 Pipecat 会陷入维护泥潭，必须确立独立的版本基线与路线图。

---

## 3. 现代化技术选型

| 维度 | 选型 | 说明 |
| :--- | :--- | :--- |
| **主语言** | **Go 1.27**（跟随最新稳定版） | `iter.Seq`、`log/slog`、`testing/synctest`、`testing.B.Loop`、现代 `net/http` 路由 |
| **原生计算 / DSP** | **Rust（Edition 2024）** | SIMD 音频 DSP、纯 Rust ONNX（`tract`）、`ort`/`candle`、WASM 编译 |
| **WASM 运行时** | **`wazero`**（纯 Go） | 零 CGO 执行内嵌 Rust WASM 模块，支持 WASM SIMD128 |
| **动态 FFI（可选）** | **`ebitengine/purego`** | 无需 CGO 与 C 编译器即可动态加载 `.so`/`.dylib`/`.dll` |
| **WebRTC** | **Pion WebRTC**（`pion/webrtc/v4`） | 纯 Go、工业级稳定、零 CGO |
| **LiveKit / SIP** | **`livekit/server-sdk-go/v2`**、**`emiago/sipgo`** | 原生 Go 实时媒体与电话信令 |
| **WebSocket** | **`coder/websocket`** | 原生 `context.Context` 支持与清晰的并发写控制 |
| **AI 服务商 SDK** | **`openai/openai-go`**、**`anthropics/anthropic-sdk-go`**、**`google.golang.org/genai`**、轻量 WS 客户端 | LLM 使用官方强类型 SDK；低延迟 STT/TTS 使用轻量自定义 WS 客户端 |
| **契约与 RPC** | **Protobuf（edition 2023）+ `buf` + Connect** | 强类型跨 Worker 消息、Job RPC 与控制面 API；`protovalidate` 校验 |
| **分布式总线** | 进程内 channel（默认）；**NATS（Core + JetStream）** 为主；**Valkey（`valkey-go`）** 为辅 | 位于 `WorkerBus` 接口之后，面向 K8s 弹性扩缩容与优雅排空设计 |
| **可观测性** | **OpenTelemetry**（Trace、Metrics、`slog` 桥接） | 标准 OTLP 导出，拆解语音链路各段耗时 |
| **命令行与配置** | **Cobra** + **koanf** | 命令行参数、`PIPEGO_*` 环境变量与 TOML/YAML 配置 |
| **Web 调试台** | TanStack Start + Tailwind CSS v4 + Biome | 可选的 RTVI 调试客户端与延迟面板（`apps/web`） |
| **工具链与仓库编排** | **`mise` + `Nx` + `golangci-lint v2`（含 `depguard`）** | 锁定工具版本、增量 `affected` CI、强制模块依赖边界 |

---

## 4. Go + Rust 混用架构

Go 与 Rust 混用成功的前提是**边界清晰、粒度足够粗**：Go 掌控全部并发编排、网络传输与云端 I/O；Rust 仅负责计算密集的音频 DSP、轻量本地推理与前后端共享的文本处理。

### 4.1 值得用 Rust 实现的模块（按 ROI 排序）

1. **音频 DSP 内核（`libs/dsp`）—— 最高 ROI**
   * 高质量重采样（`rubato`）、纯 Rust RNNoise 语音降噪（`nnnoiseless`）、EBU R128 响度测量（`ebur128`）、音频解码（`symphonia`）。
   * 编译为 **WASM（启用 SIMD128）**，通过 `//go:embed` 打包进 Go 二进制并由 `wazero` 执行。单帧 20ms 音频处理耗时远低于 1ms，且完全零 CGO。
2. **本地 VAD 与轮次检测（`libs/dsp` & `libs/smartturn`）—— 极高 ROI**
   * **Silero VAD（~2.2 MB ONNX）**：用 Rust 重写预处理与状态管理（PCM int16→float32 归一化、上下文窗口拼接、跨帧隐状态 `state` 维护），使用纯 Rust 推理引擎 **`tract`** 编译为内嵌 WASM 运行在 `wazero` 上——无外部动态库、单二进制开箱即用（32ms 音频帧耗时 < 1ms）。
   * **SmartTurn v3（~8.3 MB 量化 CPU ONNX）**：用 Rust 重写预处理（`rubato` 16kHz 重采样 + `rustfft` 实现 Whisper 80-bin Log-Mel 频谱特征提取，替代 Python `_whisper_features.py`）。若量化 ONNX 算子与延迟均满足要求，优先走纯 Rust **`tract`**（WASM/原生）；否则降级为 **`ort`** 或 **`candle`** 编译成 `cdylib` 经 `purego` 加载（仍保持 `CGO_ENABLED=0`），以利用 AVX2/AVX-512/NEON/CoreML 加速。模型放在独立模块 `libs/smartturn`（支持内嵌或按路径懒加载），避免不需要它的用户增加二进制体积。
   * **数值对齐测试**：从 Pipecat 导出真实音频的黄金测试集至 `testdata/`（逐帧 VAD 概率、Log-Mel 矩阵与 SmartTurn 完成概率），在 Rust 单元测试中校验误差（`< 1e-4`）。
3. **音频编解码（Opus / G.722）**
   * 避免高质量 Opus 编码迫使 Go 模块引入 CGO，可并入 Rust 音频模块统一对外暴露。
4. **流式文本处理（`libs/text`）—— 跨宿主复用**
   * 低延迟增量分句、Markdown 清洗与表达标签（如 `[laugh]`）解析——沿用 `tanvo/libs/expression` 模式，一套 Rust 代码同时编译给 `wazero`（Go 服务端）和 `wasm-bindgen`（浏览器端）。
5. **可选原生协议桥接（`moq-rs`、`daily-core`）—— 按需接入**
   * Pipecat 已直接采用 Rust 的 `moq-rs` 实现 Media over QUIC，Daily 底层亦为 Rust。通过轻量 Rust Sidecar 桥接，避免在 Go 中重复造轮子。

### 4.2 三层零 CGO 集成方案

| 层级 | 集成机制 | 优点 | 缺点 | 适用模块 |
| :--- | :--- | :--- | :--- | :--- |
| **第一层：内嵌 WASM** | Rust → `.wasm` → `//go:embed` → `wazero` | 严格 `CGO_ENABLED=0`、单二进制、无痛交叉编译、崩溃隔离、可复用给前端 | 不支持 GPU/CoreML；WASM SIMD128 略慢于 AVX-512 | `libs/dsp`（重采样、RNNoise、响度、Silero VAD）、`libs/text` |
| **第二层：动态 `cdylib`** | Rust → `.so`/`.dylib`/`.dll` → Go `purego` | 原生 CPU/SIMD/GPU 性能、零 IPC 开销、Go 仍保持 `CGO_ENABLED=0` | 需分发多平台动态库；C-ABI 内存生命周期需谨慎管理 | `libs/smartturn`、高性能 Opus |
| **第三层：本地 Sidecar** | Rust 独立进程，经 UDS + Protobuf/Connect 通信 | 进程彻底隔离、可独立部署 GPU、可接入任意重型原生库 | 多一个进程管理；约 50μs UDS 开销（相对 20ms 音频帧可忽略） | `moq-rs` / `daily-core` 桥接、本地 Whisper/Kokoro |

### 4.3 明确留在 Go 的部分（避坑清单）
* **Pipeline / Frame / Worker / Bus 调度**：每帧跨越 FFI 只会带来拷贝开销与调试复杂度，毫无收益。
* **WebRTC、LiveKit、WebSocket、SIP**：Go 的 Pion 与 LiveKit 生态显著优于 Rust 同类库。
* **云端 AI 服务商适配器**：纯 I/O 密集型 HTTP/WS 协议，Go 的研发与维护效率高得多。

---

## 5. 仓库目录结构与依赖方向

参考 `tanvo` 的 `go.work` 多模块组织方式（每个 `go.mod` 同时写 `require` 与相对路径 `replace`，确保 `GOWORK=off go mod tidy` 正常工作）：

```text
pipego/
├── go.work                         # 汇总所有 Go 模块
├── mise.toml                       # 锁定 go、rust、node、pnpm、buf、golangci-lint
├── nx.json  package.json  pnpm-workspace.yaml
├── .golangci.yml                   # gofumpt、goimports、exhaustive、depguard
├── docs/                           # 英文为主（*.md），简体中文参照（*.zh-CN.md）
│
├── libs/                           # 所有可复用的 SDK 模块
│   ├── frames/                     # [Go] 封闭 Frame 接口、核心帧定义、对象池
│   ├── pipeline/                   # [Go] Processor、Pipeline、ParallelPipeline、打断机制
│   ├── worker/                     # [Go] BaseWorker、WorkerRunner、Registry、Job RPC
│   ├── bus/                        # [Go] WorkerBus 端口 + 进程内 AsyncQueueBus
│   ├── audio/                      # [Go] PCM/G.711/WAV、DTMF、混音、VAD/重采样接口
│   ├── dsp/                        # [Rust → WASM + Go 宿主] rubato、nnnoiseless、ebur128、Silero VAD
│   ├── text/                       # [Rust → WASM + Go/JS 宿主] 流式分句与表达标签解析
│   ├── smartturn/                  # [Rust + Go] SmartTurn v3 ONNX 分析器（tract WASM / purego）
│   ├── turns/                      # [Go] 用户轮次起止策略
│   ├── llm/                        # [Go] LLMContext、Tool Schema、用户/助手聚合器
│   ├── rtvi/                       # [Go] RTVI 协议规范、Processor、Observer
│   ├── proto/                      # [Go + TS] Protobuf（edition 2023）、buf 配置与生成代码
│   ├── eval/                       # [Go] 行为评测框架
│   ├── transports/                 # 独立 Go 模块，实现传输层接口
│   │   ├── websocket/              # 通用 WS + Twilio/Telnyx/Plivo/Vonage 序列化器
│   │   ├── webrtc/                 # Pion WebRTC 传输层
│   │   ├── livekit/                # LiveKit Go SDK 传输层
│   │   └── sip/                    # sipgo SIP 传输层
│   └── providers/                  # 独立 Go 模块（仅依赖核心 libs/）
│       ├── openai/                 # LLM、Realtime API、STT、TTS
│       ├── anthropic/              # Claude LLM
│       ├── google/                 # Gemini LLM 与 Live API
│       ├── deepgram/               # 流式 STT 与 TTS
│       ├── elevenlabs/             # 流式 TTS
│       ├── cartesia/               # 低延迟 TTS
│       └── ...                     # 按需扩展
│
├── apps/
│   ├── pipego/                     # [Go] CLI（init、run、eval）与开发运行器
│   └── web/                        # [TS] 可选 RTVI 调试客户端与延迟视图
│
├── tools/
│   ├── nx-go/                      # Nx Go 模块推断插件
│   └── nx-cargo/                   # Nx Cargo 工作区插件
│
└── examples/                       # 可运行的单 Bot 与多 Worker 示例
```

### 依赖规则（由 `depguard` 强制）
* `libs/frames` 仅依赖 Go 标准库（如需序列化则可依赖 `libs/proto`）。
* 核心 `libs/*` 绝不导入 `libs/transports/*`、`libs/providers/*`、`apps/*` 或 `examples/*`。
* `libs/transports/*` 与 `libs/providers/*` 仅导入核心 `libs/*`（彼此之间不互相导入）。
* 只有 `apps/*` 与 `examples/*` 负责装配具体的传输层、服务商与 Worker。

---

## 6. 核心运行时设计要点

* **帧模型（`libs/frames`）**：
  * 封闭 `Frame` 接口（`isFrame()`），区分为三类：`SystemFrame`（高优插队：`StartFrame`、`CancelFrame`、`InterruptionFrame`、`ErrorFrame`）、`DataFrame`（音频、视频、文本、转写）与 `ControlFrame`（生命周期、配置、轮次边界）。
  * 每帧携带 `Interruptible() bool` 属性（默认 `true`；`EndFrame`/`StopFrame` 默认 `false`），确保用户插话打断时仅清空可打断的排队帧。
  * 音频帧在 20ms 热路径上使用 `sync.Pool` 复用字节缓冲，配合明确的所有权/释放约定以降低 GC 分配。
* **管道与处理器（`libs/pipeline`）**：
  * 每个 `Processor` 运行独立事件循环，包含高优（System）与普通（Data/Control）双队列，显式区分 `Downstream` 与 `Upstream` 方向。
  * `ProcessFrame(ctx context.Context, frame frames.Frame, dir Direction) error` 保持非阻塞；耗时操作派生受控 goroutine 并绑定作用域 `context.Context`，在收到 `InterruptionFrame` 或关闭时干净取消。
* **Worker、总线与 Job RPC（`libs/worker`、`libs/bus`）**：
  * `PipelineWorker` 为 `Pipeline` 包装源/汇节点、心跳监控与生命周期钩子。
  * `WorkerRunner` 统一管理 `SIGINT`/`SIGTERM` 优雅退出、`WorkerBus` 与 `WorkerRegistry`。
  * 跨 Worker RPC 与控制信令通过 `WorkerBus` 传输强类型 Protobuf 消息：
    * **进程内 `AsyncQueueBus`（默认）**：单机零外部依赖。
    * **NATS（Core + JetStream，分布式首选）**：亚毫秒 Pub/Sub、原生 Request-Reply 与 Queue Group 承载 Job RPC、层级 Subject 路由、贴合 K8s 短生命周期 Pod 的自动订阅回收，并支持 Leaf Node 打通边缘媒体节点与中心 GPU 集群。
    * **Valkey / Redis（`valkey-go`，分布式次选）**：基于 Sharded Pub/Sub + Streams，适配已有 Valkey/Redis 基础设施的 K8s 集群。
    * **职责边界**：`WorkerBus` 只承载控制信令、Job RPC 与语义/文本帧，不承载 20ms 高频原始 PCM 音频流（跨节点音视频或重型流式调用走 WebRTC/LiveKit 或 Connect/gRPC 双向流）；低频、强持久化的通话后后台任务（录音归档、计费、Webhook 重试）归属专用持久化任务队列（如基于 PostgreSQL 的 River），不混入实时总线。

---

## 7. 分阶段实施路线图

### Phase 0 — 仓库骨架与工程工具链
* 初始化 `go.work`、`mise.toml`、`nx.json`、`tools/nx-go`、`tools/nx-cargo` 与 `.golangci.yml`（启用 `depguard`、`exhaustive`）。
* 搭好 CI 流水线（`build`、`test -race`、`lint`、`tidy-check`、`buf-lint`、`cargo clippy`）。

### Phase 1 — 核心运行时与 Rust WASM DSP
* 实现 `libs/frames`、`libs/pipeline`、`libs/worker`、`libs/bus`、`libs/audio`、`libs/turns` 与 `libs/llm`。
* 用 Rust 实现 `libs/dsp`（`rubato` + `nnnoiseless` + 基于 `tract` 的 Silero VAD），编译为内嵌 WASM 并由 `wazero` 承载。
* 使用 `testing/synctest` 与 `-race` 建立打断、背压、排序与取消的高覆盖测试套件。

### Phase 2 — 端到端语音 Agent 闭环（MVP）
* 实现 `libs/transports/websocket`、`libs/transports/webrtc`（Pion）与 `libs/rtvi`。
* 实现一组黄金服务商：`libs/providers/deepgram`（STT）、`libs/providers/openai`（LLM + Realtime）、`libs/providers/google`（Gemini + Live）、`libs/providers/cartesia` / `libs/providers/elevenlabs`（TTS）。
* 提供可运行的端到端语音对话示例，输出并发与延迟基准测试报告（P50/P99 延迟、单核并发路数、单路内存占用）。

### Phase 3 — 生产化与生态扩展
* 补齐 `libs/transports/livekit`、`libs/transports/sip` 与电话网关序列化器（Twilio、Telnyx、Plivo）。
* 实现 `libs/smartturn`（Rust `rubato` + `rustfft` Whisper Log-Mel 特征提取 + `tract` WASM 或 `ort`/`candle` 经 `purego` 加载，并对齐 Pipecat 黄金测试集）与 `libs/text`（流式分句与表达标签解析）。
* 扩展分布式总线（**NATS** 为主、**Valkey** 为辅）、OpenTelemetry 全链路延迟看板、`libs/eval` 行为评测框架与 `apps/web` 调试台。

# PipeGo Architecture & Feasibility Blueprint

> English | [简体中文](architecture.zh-CN.md)

> PipeGo is an open-source, high-concurrency, low-latency Go framework and runtime for real-time voice and multimodal conversational AI agents. Inspired by [Pipecat](https://github.com/pipecat-ai/pipecat) and modeled on the multi-module engineering conventions of `tanvo`, PipeGo reimagines the frame-based pipeline, worker, bus, and real-time transport architecture on a modern **Go + targeted Rust** stack.

---

## 1. Positioning and Principles

### 1.1 Goals
* **Production-grade real-time concurrency**: Support hundreds to thousands of concurrent full-duplex audio/video sessions per node with predictable P99 latency, minimal GC jitter, and zero GIL contention.
* **Go-first SDK ergonomics**: PipeGo is first and foremost an idiomatic Go library for building voice/multimodal bots (using interfaces, functional options, `context.Context`, and generics)—not a literal OOP translation of Python mixins and decorators.
* **Modular, zero-bloat consumption**: Every core library, transport, and AI provider is an independent Go module in a `go.work` workspace. Users import only the transports and providers they need.
* **Zero-CGO core (`CGO_ENABLED=0`)**: All Go modules, network transports, and cloud providers compile cleanly with `CGO_ENABLED=0` for fast cross-compilation and single-binary deployment. Native DSP and lightweight ML inference are isolated in Rust via embedded WASM (`wazero`), `purego`, or sidecar processes.
* **Contract-first interoperability**: Protobuf (edition 2023) + Connect for cross-worker RPC and external control surfaces; full compatibility with the RTVI protocol for web/mobile clients.
* **Deterministic concurrency testing**: First-class `go test -race` and `testing/synctest` coverage for interruptions, timeouts, turn-taking, and frame ordering.

### 1.2 Non-Goals
* **1:1 parity with all 76+ Pipecat providers**: PipeGo prioritizes protocol-level abstractions and top-tier providers rather than mirroring every niche or legacy service.
* **In-process Python ML / PyTorch hosting**: Local heavy models (Whisper, Kokoro, Moondream, FunASR, Transformers, LangChain) will not be embedded inside the Go runtime; they integrate over standard HTTP/gRPC/WebSocket APIs (e.g., `whisper.cpp`, vLLM, or dedicated inference sidecars).
* **API-level compatibility with Pipecat**: Where Pipecat carries Python-specific patterns or historical abstractions, PipeGo adopts idiomatic Go designs.

### 1.3 Engineering Principles
1. **Bottom-up core**: Build pure, self-contained core libraries (`frames`, `pipeline`, `worker`, `bus`, `audio`, `turns`) with comprehensive `synctest` and `-race` tests before wiring transports and providers.
2. **No CGO in Go**: Keep `CGO_ENABLED=0` across all Go modules; delegate SIMD DSP and ML inference to Rust via `wazero` (WASM), `purego` (dynamic `cdylib`), or sidecar processes.
3. **Standalone modules**: Every module under `libs/` (including `libs/transports/` and `libs/providers/`), `apps/`, `tools/`, and `examples/` is independently testable via `go test ./...` without requiring Nx; Nx is strictly for orchestration and caching.
4. **Strict dependency direction**: Enforced by `depguard` in `.golangci.yml`. Core `libs/*` never depend on `libs/transports/*` or `libs/providers/*`; `libs/providers/*` and `libs/transports/*` depend only on core `libs/*`.
5. **Observability as a first-class citizen**: Instrument end-to-end voice latency (VAD → STT → LLM TTFT → TTS TTFB → Audio Out) using OpenTelemetry (traces, metrics) and `log/slog`.

---

## 2. Feasibility & Trade-Off Analysis

### 2.1 Subsystem Feasibility vs. Pipecat

Pipecat comprises ~257k lines of Python across 829 files, of which ~111k LoC live in `services/` (76 providers) and ~26k LoC in `transports/`. The core runtime (`frames`, `pipeline`, `workers`, `bus`, `registry`, `observers`, `turns`) is ~35–50k LoC and maps naturally to Go.

| Subsystem | Upstream Scale | Feasibility in PipeGo | Notes & Strategy |
| :--- | :--- | :--- | :--- |
| **Core Engine** (`frames`, `pipeline`, `workers`, `bus`, `registry`, `observers`) | ~34k LoC | **Very High** | Go goroutines, channels, `context.Context`, and `sync.Pool` are an ideal fit for bidirectional frame pipelines, priority system frames, and interruption propagation. |
| **Network Transports & Serializers** (`webrtc`, `livekit`, `websocket`, `sip`, telephony) | ~30k LoC | **Very High** | **Pion WebRTC** (pure Go), **LiveKit Go SDK** (LiveKit itself is written in Go), `coder/websocket`, and `sipgo` outperform Python equivalents (`aiortc`/PyAV). *Exception*: Daily has no official Go SDK (`daily-core` is Rust). |
| **Cloud AI Providers** (STT, TTS, LLM, Realtime) | ~111k LoC (76 providers) | **High (Scoped)** | 90%+ of cloud providers expose HTTP/SSE, WebSocket, or gRPC. Official Go SDKs cover OpenAI, Anthropic, Google GenAI, and AWS Bedrock; streaming STT/TTS (Deepgram, Cartesia, ElevenLabs) are clean lightweight WebSocket clients. |
| **Audio DSP & Local VAD / Turn Detection** (`audio`, `turns`) | ~14k LoC | **Medium (Hybrid Rust)** | PCM, WAV, G.711 (μ-law/A-law), and DTMF are trivial in Go. High-quality resampling, RNNoise, loudness, Silero VAD, and SmartTurn v3 require DSP/ONNX—solved cleanly via Rust (`wazero` WASM / `purego`). |
| **Local Heavy ML** (Whisper, Kokoro, PyTorch) | Optional extras | **Low (Non-Goal)** | Delegate to external inference servers over HTTP/gRPC. |
| **RTVI, Flows, Evals & CLI** | ~20k LoC | **Very High** | Single-binary CLI + concurrent behavioral eval runner + Protobuf/JSON RTVI spec. |

### 2.2 Advantages of Go

1. **5x–20x higher session density and lower memory footprint**: No Python GIL or per-object interpreter overhead; audio buffers are recycled via `sync.Pool`.
2. **Stable P99 real-time latency**: Go's M:N scheduler prevents CPU-bound work (JSON parsing, resampling, VAD) from blocking the audio event loop—eliminating a primary source of jitter in single-threaded `asyncio` pipelines.
3. **Superior WebRTC & media transport ecosystem**: Pure-Go Pion WebRTC and native LiveKit Go SDK avoid FFmpeg/PyAV deployment fragility.
4. **Millisecond cold starts & single-binary delivery**: Critical for autoscaling voice agents in Kubernetes/Serverless environments (tens of MB vs. 1–3 GB Python container images).
5. **Compile-time safety & concurrency verification**: Static typing, `-race`, and `testing/synctest` catch race conditions and cancellation bugs in complex barge-in state machines early.

### 2.3 Disadvantages & Risks

1. **Smaller AI/ML developer community**: Most AI prototyping happens in Python; Go appeals primarily to backend, platform, and telecom/RTC engineering teams.
2. **Less syntactic sugar for framework DSLs**: Python decorators (`@tool`, `@job`, `@event_handler`), mixins, and dynamic `**kwargs` must be replaced by clean Go idioms (functional options, interfaces, generics, or codegen) to avoid verbose boilerplate.
3. **No native sum types for 100+ Frame types**: Simulated via a sealed `Frame` interface (`isFrame()`) combined with `type switch` and static analysis (`exhaustive`).
4. **Proprietary/C++ SDK gaps**: Daily (`daily-core`) and commercial filters (Krisp, Koala) lack native Go SDKs.
5. **Fast-moving upstream**: Tracking every Pipecat feature 1:1 is unsustainable; PipeGo should define its own clean release baseline and roadmap.

---

## 3. Technology Stack

| Layer | Choice | Rationale |
| :--- | :--- | :--- |
| **Primary Language** | **Go 1.27** (latest stable) | `iter.Seq`, `log/slog`, `testing/synctest`, `testing.B.Loop`, modern `net/http` routing |
| **Native Compute / DSP** | **Rust (Edition 2024)** | SIMD audio DSP, pure-Rust ONNX (`tract`), `ort`/`candle`, WASM compilation |
| **WASM Runtime** | **`wazero`** (pure Go) | Zero-CGO execution of embedded Rust WASM modules with SIMD128 support |
| **Dynamic FFI (Optional)** | **`ebitengine/purego`** | Load native `.so`/`.dylib`/`.dll` without CGO or a C toolchain |
| **WebRTC** | **Pion WebRTC** (`pion/webrtc/v4`) | Pure Go, battle-tested, zero CGO |
| **LiveKit / SIP** | **`livekit/server-sdk-go/v2`**, **`emiago/sipgo`** | Native Go real-time media and telephony |
| **WebSocket** | **`coder/websocket`** | First-class `context.Context`, clean concurrent write handling |
| **AI Provider SDKs** | **`openai/openai-go`**, **`anthropics/anthropic-sdk-go`**, **`google.golang.org/genai`**, lightweight WS clients | Official typed SDKs for LLMs; minimal custom WS clients for low-latency STT/TTS |
| **Contracts & RPC** | **Protobuf (edition 2023) + `buf` + Connect** | Strongly typed cross-worker bus messages, job RPC, and control APIs; `protovalidate` |
| **Distributed Bus** | In-process channels (default); **NATS (Core + JetStream)** primary; **Valkey (`valkey-go`)** secondary | Pluggable behind `WorkerBus`; designed for K8s autoscaling and graceful draining |
| **Observability** | **OpenTelemetry** (traces, metrics, `slog` bridge) | Standard OTLP export for voice-pipeline latency breakdown |
| **CLI & Config** | **Cobra** + **koanf** | Flags, `PIPEGO_*` env vars, and TOML/YAML config |
| **Web Debug Console** | TanStack Start + Tailwind CSS v4 + Biome | Optional RTVI client & latency inspector (`apps/web`) |
| **Toolchain & Monorepo** | **`mise` + `Nx` + `golangci-lint v2` (`depguard`)** | Reproducible tool versions, incremental `affected` CI, strict module boundaries |

---

## 4. Go + Rust Hybrid Architecture

Mixing Go and Rust delivers the best of both worlds **only if the boundary stays narrow and coarse-grained**. Go owns all concurrency, networking, pipeline orchestration, and provider I/O; Rust owns compute-intensive audio DSP, lightweight local ML inference, and shared text processing.

### 4.1 What Belongs in Rust (Ordered by ROI)

1. **Audio DSP Kernel (`libs/dsp`) — Highest ROI**
   * High-quality resampling (`rubato`), noise suppression (`nnnoiseless`, pure-Rust RNNoise), EBU R128 loudness (`ebur128`), and audio decoding (`symphonia`).
   * Compiled to **WASM (SIMD128)** and embedded into Go via `//go:embed` + `wazero`. Processing a 20ms PCM frame takes well under 1ms with zero CGO.
2. **Local VAD & Turn Detection (`libs/dsp` & `libs/smartturn`) — Very High ROI**
   * **Silero VAD (~2.2 MB ONNX)**: Rewritten in Rust (PCM int16→float32 normalization, context windowing, recurrent `state` tensor management) using pure-Rust **`tract`** compiled to embedded WASM on `wazero`—zero external dynamic libraries, single-binary out of the box (<1ms per 32ms frame).
   * **SmartTurn v3 (~8.3 MB quantized CPU ONNX)**: Rewritten in Rust (`rubato` 16kHz resampling + `rustfft` 80-bin Whisper Log-Mel feature extraction, replacing Python's `_whisper_features.py`). Prefer pure-Rust **`tract`** (WASM/native) if all quantized ONNX ops are supported within latency budgets; fall back to **`ort`** or **`candle`** as a native `cdylib` loaded via `purego` (still `CGO_ENABLED=0`) for AVX2/AVX-512/NEON/CoreML acceleration. Kept in a separate `libs/smartturn` module (embedded or lazy-loaded by path) so users who do not need SmartTurn avoid the extra binary size.
   * **Numerical parity**: Golden `testdata/` fixtures exported from Pipecat (frame-by-frame VAD probabilities, Log-Mel spectrograms, and SmartTurn completion scores) are verified in Rust unit tests within tight tolerances (`< 1e-4`).
3. **Audio Codecs (Opus / G.722)**
   * Avoids forcing CGO onto Go modules when high-quality Opus encoding is required; co-located in the Rust audio module.
4. **Streaming Text Processing (`libs/text`) — Cross-Host Reuse**
   * Low-latency incremental sentence segmentation, Markdown stripping, and expressive tag parsing (`[laugh]`, etc.)—following `tanvo/libs/expression`, compiled to both `wazero` (Go server) and `wasm-bindgen` (browser client).
5. **Optional Native Protocol Bridges (`moq-rs`, `daily-core`) — On Demand**
   * Pipecat already relies on Rust's `moq-rs` for Media over QUIC, and Daily's core SDK is Rust. Bridging them via a thin Rust sidecar avoids reimplementing complex protocols in Go.

### 4.2 Integration Tiers (All Zero-CGO)

| Tier | Mechanism | Pros | Cons | Target Modules |
| :--- | :--- | :--- | :--- | :--- |
| **Tier 1: Embedded WASM** | Rust → `.wasm` → `//go:embed` → `wazero` | `CGO_ENABLED=0`, single binary, trivial cross-compile, crash-isolated, web-reusable | No GPU/CoreML; WASM SIMD128 slower than AVX-512 | `libs/dsp` (resampler, RNNoise, loudness, Silero VAD), `libs/text` |
| **Tier 2: Dynamic `cdylib`** | Rust → `.so`/`.dylib`/`.dll` → Go `purego` | Native CPU/SIMD/GPU speed, zero IPC overhead, Go stays `CGO_ENABLED=0` | Per-OS/arch shared library distribution; careful C-ABI memory lifecycle | `libs/smartturn`, high-perf Opus |
| **Tier 3: Local Sidecar** | Rust binary over Unix Domain Socket + Protobuf/Connect | Full process isolation, independent GPU scaling, arbitrary native deps | Extra process lifecycle; ~50μs UDS overhead (negligible vs. 20ms audio frames) | `moq-rs` / `daily-core` bridges, local Whisper/Kokoro |

### 4.3 What Stays Strictly in Go (Anti-Patterns to Avoid)
* **Pipeline / Frame / Worker / Bus scheduling**: Crossing FFI per frame for orchestration adds overhead and complexity with zero benefit.
* **WebRTC, LiveKit, WebSocket, SIP**: Go's Pion and LiveKit ecosystems are more mature and active than Rust equivalents.
* **Cloud AI providers (OpenAI, Anthropic, Google, Deepgram, ElevenLabs, etc.)**: I/O-bound HTTP/WS adapters are far faster to build and maintain in Go.

---

## 5. Repository Layout & Dependency Direction

Modeled on `tanvo`'s multi-module `go.work` workspace (with relative `replace` directives in each `go.mod` so `GOWORK=off go mod tidy` works cleanly):

```text
pipego/
├── go.work                         # Aggregates all Go modules
├── mise.toml                       # Pins go, rust, node, pnpm, buf, golangci-lint
├── nx.json  package.json  pnpm-workspace.yaml
├── .golangci.yml                   # gofumpt, goimports, exhaustive, depguard
├── docs/                           # English primary (*.md) + Simplified Chinese (*.zh-CN.md)
│
├── libs/                           # All reusable SDK modules
│   ├── frames/                     # [Go] Sealed Frame interface, core frames, pooling
│   ├── pipeline/                   # [Go] Processor, Pipeline, ParallelPipeline, interruption
│   ├── worker/                     # [Go] BaseWorker, WorkerRunner, Registry, Job RPC
│   ├── bus/                        # [Go] WorkerBus port + in-process AsyncQueueBus
│   ├── audio/                      # [Go] PCM/G.711/WAV, DTMF, mixer, VAD/Resampler interfaces
│   ├── dsp/                        # [Rust → WASM + Go host] rubato, nnnoiseless, ebur128, Silero VAD
│   ├── text/                       # [Rust → WASM + Go/JS host] streaming sentence & expression parser
│   ├── smartturn/                  # [Rust + Go] SmartTurn v3 ONNX analyzer (tract WASM / purego)
│   ├── turns/                      # [Go] User turn start/stop strategies
│   ├── llm/                        # [Go] LLMContext, Tool schema, user/assistant aggregators
│   ├── rtvi/                       # [Go] RTVI protocol spec, Processor, Observer
│   ├── proto/                      # [Go + TS] Protobuf (edition 2023), buf config, generated code
│   ├── eval/                       # [Go] Behavioral evaluation harness
│   ├── transports/                 # Independent Go modules implementing transport interfaces
│   │   ├── websocket/              # Generic WS + Twilio/Telnyx/Plivo/Vonage serializers
│   │   ├── webrtc/                 # Pion WebRTC transport
│   │   ├── livekit/                # LiveKit Go SDK transport
│   │   └── sip/                    # sipgo SIP transport
│   └── providers/                  # Independent Go modules (each depends only on core libs/)
│       ├── openai/                 # LLM, Realtime API, STT, TTS
│       ├── anthropic/              # Claude LLM
│       ├── google/                 # Gemini LLM & Live API
│       ├── deepgram/               # Streaming STT & TTS
│       ├── elevenlabs/             # Streaming TTS
│       ├── cartesia/               # Low-latency TTS
│       └── ...                     # Added on demand
│
├── apps/
│   ├── pipego/                     # [Go] CLI (init, run, eval) & dev runner
│   └── web/                        # [TS] Optional RTVI debug client & latency viewer
│
├── tools/
│   ├── nx-go/                      # Nx Go module inference plugin
│   └── nx-cargo/                   # Nx Cargo workspace plugin
│
└── examples/                       # Runnable single-bot & multi-worker examples
```

### Dependency Rules (Enforced by `depguard`)
* `libs/frames` depends only on the Go standard library (and `libs/proto` if serialized).
* Core `libs/*` never import `libs/transports/*`, `libs/providers/*`, `apps/*`, or `examples/*`.
* `libs/transports/*` and `libs/providers/*` import only core `libs/*` (never each other).
* Only `apps/*` and `examples/*` wire concrete transports, providers, and workers together.

---

## 6. Core Runtime Design Highlights

* **Frames (`libs/frames`)**:
  * A sealed `Frame` interface (`isFrame()`) with distinct categories: `SystemFrame` (high-priority queue bypass: `StartFrame`, `CancelFrame`, `InterruptionFrame`, `ErrorFrame`), `DataFrame` (audio, video, text, transcription), and `ControlFrame` (lifecycle, settings, turn boundaries).
  * Every frame carries an `Interruptible() bool` property (default `true`; `EndFrame`/`StopFrame` default `false`) so barge-in drains only interruptible queued frames.
  * Audio frames use pooled byte buffers (`sync.Pool`) with explicit ownership/release semantics to minimize GC allocations on the 20ms hot path.
* **Pipeline & Processors (`libs/pipeline`)**:
  * Each `Processor` runs a dedicated event loop with two priority lanes (system frames ahead of data/control frames) and explicit `Direction` (`Downstream` / `Upstream`).
  * `ProcessFrame(ctx context.Context, frame frames.Frame, dir Direction) error` must remain non-blocking; slow operations spawn tracked goroutines tied to a scoped `context.Context` that cancels cleanly on `InterruptionFrame` or shutdown.
* **Workers, Bus & Jobs (`libs/worker`, `libs/bus`)**:
  * `PipelineWorker` wraps a `Pipeline` with source/sink endpoints, heartbeat monitoring, and lifecycle hooks.
  * `WorkerRunner` manages `SIGINT`/`SIGTERM` graceful shutdown, `WorkerBus`, and `WorkerRegistry`.
  * Cross-worker RPC and control signaling use typed Protobuf messages over `WorkerBus`:
    * **In-process `AsyncQueueBus` (default)**: zero external dependencies for single-node deployments.
    * **NATS (Core + JetStream, primary distributed backend)**: sub-millisecond pub/sub, native request-reply and queue groups for Job RPC, hierarchical subject routing, ephemeral K8s pod lifecycle safety, and Leaf Node support for edge-to-GPU topologies.
    * **Valkey / Redis (`valkey-go`, secondary distributed backend)**: Sharded Pub/Sub + Streams adapter for K8s clusters that already operate Valkey/Redis.
    * **Scope boundary**: `WorkerBus` carries control signals, job RPC, and semantic/text frames—not high-frequency 20ms raw PCM streams (use WebRTC/LiveKit or Connect/gRPC bidirectional streaming for media/heavy streams). Durable, low-frequency post-call background jobs (recording archival, billing, outbound webhooks) belong to a dedicated job queue (e.g., River on PostgreSQL) rather than the real-time bus.

---

## 7. Phased Implementation Roadmap

### Phase 0 — Repository & Toolchain Foundation
* Initialize `go.work`, `mise.toml`, `nx.json`, `tools/nx-go`, `tools/nx-cargo`, and `.golangci.yml` (with `depguard` and `exhaustive`).
* Establish CI matrix (`build`, `test -race`, `lint`, `tidy-check`, `buf-lint`, `cargo clippy`).

### Phase 1 — Core Runtime & Rust WASM DSP
* Implement `libs/frames`, `libs/pipeline`, `libs/worker`, `libs/bus`, `libs/audio`, `libs/turns`, and `libs/llm`.
* Build `libs/dsp` in Rust (`rubato` + `nnnoiseless` + Silero VAD via `tract`) compiled to embedded WASM on `wazero`.
* Achieve high test coverage for interruption, backpressure, ordering, and cancellation using `testing/synctest` and `-race`.

### Phase 2 — End-to-End Voice Agent MVP
* Implement `libs/transports/websocket`, `libs/transports/webrtc` (Pion), and `libs/rtvi`.
* Implement a golden provider set: `libs/providers/deepgram` (STT), `libs/providers/openai` (LLM + Realtime), `libs/providers/google` (Gemini + Live), `libs/providers/cartesia` / `libs/providers/elevenlabs` (TTS).
* Deliver runnable voice-agent examples and publish latency/concurrency benchmarks (P50/P99 latency, concurrent sessions per core, memory per session).

### Phase 3 — Production Hardening & Ecosystem
* Add `libs/transports/livekit`, `libs/transports/sip`, and telephony serializers (Twilio, Telnyx, Plivo).
* Add `libs/smartturn` (Rust `rubato` + `rustfft` Whisper Log-Mel + `tract` WASM or `ort`/`candle` via `purego`, verified against Pipecat golden fixtures) and `libs/text` (streaming sentence/expression parser).
* Add distributed bus backends (**NATS** primary, **Valkey** secondary), OpenTelemetry latency dashboards, `libs/eval` behavioral evaluation harness, and `apps/web` debug console.

# PipeGo Architecture Blueprint

> English | [简体中文](architecture.zh-CN.md)

> Related: [Feature & Test Parity](parity.md) · [AGENTS.md](../AGENTS.md)

> PipeGo is an open-source, high-concurrency, low-latency Go framework and runtime for real-time voice and multimodal conversational AI agents. Inspired by [Pipecat](https://github.com/pipecat-ai/pipecat) and modeled on the multi-module engineering conventions of `tanvo`, PipeGo implements the complete modern real-time agent architecture on a **Go (`CGO_ENABLED=0`) + targeted Rust** stack.

---

## 1. Positioning and Principles

### 1.1 Goals
* **Production-grade real-time concurrency**: Support hundreds to thousands of concurrent full-duplex audio/video sessions per node with predictable P99 latency, minimal GC jitter, and zero GIL contention.
* **Complete core framework parity**: Implement every modern real-time voice/multimodal subsystem—frames, bidirectional priority pipelines, filters, service switchers, observers, workers, bus, registry, job RPC, audio DSP/mixing/recording/DTMF, turn strategies/muting/idle control, structured conversation flows, streaming text/expressive parsing, RTVI, behavioral evals, and CLI/runner.
* **Go-first SDK ergonomics**: Idiomatic Go APIs using interfaces, functional options, `context.Context`, and generics.
* **Modular, zero-bloat consumption**: Every core library, transport, and AI provider is an independent Go module in `go.work`. Users import only the transports and providers they need.
* **Zero-CGO core (`CGO_ENABLED=0`)**: All Go modules, network transports, and cloud providers compile cleanly with `CGO_ENABLED=0`. Native DSP and lightweight ML inference live in Rust via embedded WASM (`wazero`), `purego`, or sidecar processes.
* **Contract-first interoperability**: Protobuf (`edition = "2023"`) + `buf` + Connect for cross-worker bus envelopes, Job RPC, and control surfaces; full RTVI protocol support for web/mobile clients.
* **Deterministic concurrency testing**: First-class `go test -race` and `testing/synctest` coverage across all core runtime behaviors, porting upstream test suites alongside PipeGo-specific concurrency tests.

### 1.2 Scope Boundaries
* **Providers**: Implement a golden set of top-tier cloud providers (OpenAI, Anthropic, Google Gemini, Deepgram, Cartesia, ElevenLabs) plus clean extension interfaces; additional providers are added on demand as independent modules under `libs/providers/*`.
* **Local heavy ML**: Large models (Whisper, Kokoro, Moondream, PyTorch/Transformers) run outside the Go runtime and connect over standard HTTP/gRPC/WebSocket APIs.

### 1.3 Engineering Principles
1. **Bottom-up core**: Build self-contained core libraries with `-race` and `synctest` coverage before higher layers.
2. **No CGO in Go**: Keep `CGO_ENABLED=0` across every Go module.
3. **Standalone modules**: Every module under `libs/` (including `libs/transports/` and `libs/providers/`), `apps/`, `tools/`, and `examples/` is independently testable via `go test -race ./...` without requiring Nx.
4. **Strict dependency direction**: Enforced by `depguard` in `.golangci.yml`. Core `libs/*` never import `libs/transports/*`, `libs/providers/*`, `apps/*`, or `examples/*`; transports and providers never import each other.
5. **Observability as a first-class citizen**: Libraries use the OpenTelemetry API only (`libs/otel`) plus `log/slog`; applications wire SDKs and exporters.

---

## 2. Technology Stack

| Layer | Choice | Rationale |
| :--- | :--- | :--- |
| **Primary Language** | **Go 1.27** | `iter.Seq`, `log/slog`, `testing/synctest`, `testing.B.Loop`, modern `net/http` routing |
| **Native Compute / DSP** | **Rust (Edition 2024)** | SIMD audio DSP, pure-Rust Silero VAD, Whisper Log-Mel, streaming text/expressive parsing |
| **WASM Runtime** | **`wazero`** (pure Go) | Zero-CGO execution of embedded Rust WASM modules with SIMD128 support |
| **Dynamic FFI (Optional)** | **`ebitengine/purego`** | Optional zero-CGO loading of native `cdylib` modules (e.g., hardware-accelerated ONNX Runtime) |
| **WebRTC** | **Pion WebRTC** (`pion/webrtc/v4`) | Pure Go, battle-tested, zero CGO |
| **LiveKit / SIP** | **`livekit/server-sdk-go/v2`**, **`emiago/sipgo`**, **`pion/rtp`** | Native Go real-time rooms and SIP/RTP telephony |
| **WebSocket** | **`coder/websocket`** | First-class `context.Context` and clean concurrent writes |
| **Contracts & RPC** | **Protobuf (`edition = "2023"`) + `buf` + Connect** | Typed bus envelopes, Job RPC, and control APIs (`libs/proto`) |
| **Distributed Bus** | In-process `AsyncQueueBus` (default); **NATS (Core + JetStream)** primary; **Valkey (`valkey-go`)** secondary | Pluggable behind `WorkerBus`; designed for K8s autoscaling and graceful draining |
| **Observability** | **OpenTelemetry API** + `log/slog` | End-to-end voice pipeline latency, TTFB, turn tracking, and interruption metrics |
| **CLI & Config** | **Cobra** + **koanf** + YAML scenarios | Flags, `PIPEGO_*` env vars, `pipego.toml`, and behavioral eval runner |
| **Toolchain & Monorepo** | **`mise` + `Nx` + `golangci-lint v2` (`depguard`)** | Reproducible tool versions, incremental `affected` CI, strict module boundaries |

---

## 3. Go + Rust Hybrid Architecture

Go owns all concurrency, networking, pipeline orchestration, flows, transports, and cloud provider I/O. Rust is reserved strictly for narrow-interface compute kernels:

| Module | Responsibilities | Crates / Models | Integration |
| :--- | :--- | :--- | :--- |
| **`libs/dsp`** | Windowed-sinc resampling, RNNoise denoising, pure-Rust Silero VAD v5 (16kHz) | `rubato`, `nnnoiseless`, `prost`, `silero_vad.onnx` (~2.2 MB) | Embedded WASM (`//go:embed`) via `wazero` (`CGO_ENABLED=0`) |
| **`libs/text`** | Streaming sentence segmentation (abbreviations, decimals, CJK), Markdown stripping, expressive tag parsing | `serde`, `serde_json` | Embedded WASM via `wazero` (Go) and optional `wasm-bindgen` (Web) |
| **`libs/smartturn`** | Whisper 80-bin Log-Mel spectrogram extraction, 8-second sliding audio buffer, SmartTurn v3 end-of-turn prediction | `rustfft`, `smart-turn-v3.2-cpu.onnx` (~8.3 MB) | Embedded WASM via `wazero` (or optional `ort`/`purego` native acceleration) |
| **Optional Protocol Bridges** | Native Rust media transports (`moq-rs`, `daily-core`) on demand | `moq-rs`, `daily-core` | Isolated Rust sidecar over Unix Domain Socket + Protobuf/Connect |

---

## 4. Repository Layout & Dependency Direction

Every Go module uses `github.com/greatacademy/pipego/<dir>` and declares in-repo dependencies in both `go.work` and local `go.mod` (`require` + relative `replace`) so `GOWORK=off go mod tidy` works standalone:

```text
pipego/
├── go.work  go.work.sum
├── mise.toml  nx.json  package.json  pnpm-workspace.yaml  .golangci.yml
├── .github/workflows/ci.yml        # Full Go + Rust + buf CI pipeline
├── deploy/                         # Dockerfile (CGO_ENABLED=0) & K8s manifests
├── docs/                           # English primary (*.md) + Simplified Chinese (*.zh-CN.md)
│
├── libs/                           # All reusable SDK modules
│   ├── proto/                      # [Go] Protobuf (edition 2023), buf config, generated types
│   ├── frames/                     # [Go] Sealed Frame interface, full frame taxonomy, AudioPool
│   ├── pipeline/                   # [Go] Processor, Pipeline, ParallelPipeline, Filters, ServiceSwitcher, Observers
│   ├── bus/                        # [Go] WorkerBus port, AsyncQueueBus, BridgeProcessor
│   │   ├── nats/                   # [Go] Primary distributed bus (NATS Core + JetStream, K8s Drain)
│   │   └── valkey/                 # [Go] Secondary distributed bus (Valkey Pub/Sub)
│   ├── worker/                     # [Go] BaseWorker, PipelineWorker, Registry, Job RPC, WorkerRunner
│   ├── audio/                      # [Go] PCM, G.711, WAV, DTMF + Aggregator, VADController, SpeechSegmentBuffer, AudioBufferProcessor, Mixer
│   ├── dsp/                        # [Rust → WASM + Go host] rubato, nnnoiseless, Silero VAD v5
│   ├── text/                       # [Rust → WASM + Go host] SentenceSegmenter, Markdown, Expressive, SkipTags, PatternPair
│   ├── smartturn/                  # [Rust → WASM + Go host] Whisper Log-Mel + SmartTurn v3 TurnAnalyzer
│   ├── turns/                      # [Go] UserTurnStart/Stop strategies, UserMute strategies, UserIdleController, TurnController
│   ├── llm/                        # [Go] Context, ToolRegistry, User/Assistant Aggregators, ContextSummarizer
│   ├── flows/                      # [Go] Structured multi-stage conversational FlowManager & Node engine
│   ├── rtvi/                       # [Go] RTVI protocol messages, Processor, Observer
│   ├── otel/                       # [Go] OpenTelemetry API-only latency/TTFB/interruption observer
│   ├── eval/                       # [Go] Behavioral evaluation harness (YAML scenarios, assertions, JSONL reports)
│   ├── transports/                 # Independent transport Go modules
│   │   ├── websocket/              # coder/websocket + JSON/Twilio/Telnyx/Plivo serializers
│   │   ├── webrtc/                 # Pion WebRTC v4 (audio track + DataChannel + HTTP SDP)
│   │   ├── livekit/                # LiveKit Go SDK v2 (rooms, audio tracks, DataPackets, JWT)
│   │   └── sip/                    # sipgo + pion/rtp (SIP INVITE/SDP + G.711 PCMU RTP)
│   └── providers/                  # Independent AI provider Go modules
│       ├── openai/                 # Chat Completions streaming + tools, TTS, Realtime WS
│       ├── anthropic/              # Claude Messages streaming + tools
│       ├── google/                 # Gemini SSE streaming + Gemini Live WS
│       ├── deepgram/               # Streaming WS STT + Aura HTTP TTS
│       ├── cartesia/               # Low-latency WS TTS
│       └── elevenlabs/             # Stream-input WS TTS
│
├── apps/
│   └── pipego/                     # [Go] CLI (version, init, run with koanf, eval)
│
├── tools/
│   ├── nx-go/                      # Nx Go module inference plugin
│   └── nx-cargo/                   # Nx Cargo workspace plugin
│
└── examples/
    ├── voice-bot/                  # End-to-end WebSocket + WebRTC + Silero VAD + RTVI voice agent
    └── multi-worker/               # Multi-worker Job RPC & fan-out JobGroup example
```

### Dependency Rules (Enforced by `depguard`)
* `libs/frames` depends only on the Go standard library (and `libs/proto` if serialized).
* Core `libs/*` never import `libs/transports/*`, `libs/providers/*`, `apps/*`, or `examples/*`.
* `libs/transports/*` and `libs/providers/*` import only core `libs/*` (never each other).
* Only `apps/*` and `examples/*` wire concrete transports, providers, and OTel SDKs/exporters.

---

## 5. Core Runtime Architecture

### 5.1 Frames & Memory Pooling (`libs/frames`)
* Sealed `Frame` interface (`isFrame()`) categorized into `SystemFrame`, `DataFrame`, and `ControlFrame`.
* Per-frame `Interruptible() bool` with instance-level `SetInterruptible(bool)` override (for uninterruptible speech+action sequences).
* `AudioPool` (`sync.Pool`) recycles PCM16 buffers on the 20ms audio hot path.

### 5.2 Pipeline, Filters, Switching & Observers (`libs/pipeline`)
* Dual priority queues per processor (`SystemFrame` bypasses `DataFrame`/`ControlFrame`); `InterruptionFrame` atomically drains only interruptible queued frames and cancels turn-scoped goroutines (`GoTurn`).
* Built-in processors: `FuncProcessor`, `FrameFilter`, `WakeCheckFilter`, `IdleFrameProcessor`, `FrameLogger`, `ServiceSwitcher`, `Pipeline`, and `ParallelPipeline`.
* Built-in observers: `TurnTrackingObserver`, `UserBotLatencyObserver`, `ErrorObserver`, `FunctionCallObserver`, `SpeakingObserver`, `StartupTimingObserver`, and `ServiceMetricsObserver`.

### 5.3 Workers, Bus & Communication Tiers (`libs/worker`, `libs/bus`, `libs/proto`)
* `PipelineWorker` wraps a `Pipeline` as a runnable worker managed by `WorkerRunner` (`SIGINT`/`SIGTERM` graceful shutdown, `AutoEnd` or long-lived server mode).
* `WorkerRegistry` tracks active workers and fires `Watch` readiness callbacks.
* `WorkerBus` carries typed control signals, Job RPC (`CallJob`, `CallJobGroup` with streaming updates), and semantic frames:
  * **Default**: in-process `AsyncQueueBus` (zero external dependencies).
  * **K8s Primary**: `libs/bus/nats` (NATS Core + JetStream, hierarchical subject routing, graceful `Drain()`).
  * **K8s Secondary**: `libs/bus/valkey` (Valkey Pub/Sub).
  * High-frequency 20ms raw PCM streams use WebRTC/LiveKit/RTP or Connect/gRPC streaming rather than the control bus.

### 5.4 Audio, Turns, Flows & Text (`libs/audio`, `libs/turns`, `libs/flows`, `libs/text`)
* `libs/audio`: PCM16/float32, G.711 μ-law/A-law, WAV, DTMF generator + `DTMFAggregator`, `SpeechSegmentBuffer`, `AudioBufferProcessor` (full-duplex user+bot recording to local/pluggable storage), `AudioMixer`, and `VADController`.
* `libs/turns`: composable `UserTurnStartStrategy` (VAD, transcription, wake-phrase, min-words), `UserTurnStopStrategy` (VAD, speech timeout, `TurnAnalyzer`), `UserMuteStrategy` (always, first-speech, function-call, until-first-bot-complete), and `UserIdleController`.
* `libs/flows`: declarative node-based conversational state machine (`FlowManager`, `NodeConfig`, `PreActions`, `PostActions`, context strategies, tool-driven transitions).
* `libs/text`: Rust WASM sentence segmentation, Markdown stripping, expressive tags, plus Go `SkipTagsAggregator` and `PatternPairAggregator`.

# PipeGo Architecture Blueprint

> English | [简体中文](architecture.zh-CN.md)

> Related: [Pipecat Parity Matrix](pipecat-parity.md) · [LiveKit & LiveKit Agents Inspirations](livekit-inspirations.md) · [Client Integration Guide](client-integration.md) · [AGENTS.md](../AGENTS.md)

> PipeGo is an open-source, high-concurrency, low-latency Go framework and runtime for real-time voice and multimodal conversational AI agents. Inspired by [Pipecat](https://github.com/pipecat-ai/pipecat), PipeGo implements the complete modern real-time agent architecture on a **Go (`CGO_ENABLED=0`) + targeted Rust** stack with an idiomatic Go root layout.

---

## 1. Positioning and Principles

### 1.1 Goals
* **Production-grade real-time concurrency**: Support hundreds to thousands of concurrent full-duplex audio/video sessions per node with predictable P99 latency, minimal GC jitter, and zero GIL contention.
* **Complete core framework parity**: Implement every modern real-time voice/multimodal subsystem—frames, bidirectional priority pipelines, clocks, producer/consumer side-channels, file storage, video samplers, predictive delegation, voicemail gating, security guards, filters, service switchers, observers, workers, bus (Local/NATS/Valkey/PGMQ + UI channels), registry, job RPC, audio DSP/codecs/mixing/S3 recording/DTMF, classifiers, expressive perception & tone tagging, turn strategies/muting/idle/eager speculation, context summarization & TTS caching, structured conversation flows, streaming text/13 TTS transforms, RTVI v1.0, autonomous persona & audio evals, and CLI/runner.
* **Go-first SDK ergonomics**: Idiomatic Go APIs using interfaces, functional options, `context.Context`, and generics — with clean root imports (`github.com/greatacademy/pipego/pipeline`, `.../providers/openai`, `.../transports/webrtc`).
* **Pragmatic 14-module layout**: A lightweight root module (`github.com/greatacademy/pipego`) bundles all core packages (including generic `harness/` orchestration and zero-dependency `harness/pig/rpc`), all 11 pure-HTTP/WS AI providers, and lightweight transports with zero `replace` directives; heavy transports (`webrtc`, `livekit`, `sip`, `whatsapp`), distributed bus drivers (`nats`, `valkey`), embedded-WASM/ONNX modules (`dsp`, `text`, `smartturn`), in-process PiG SDK (`harness/pig/embed` with isolated `AppHome`), Go client (`client`), CLI (`cmd/pipego`), and `examples` stay isolated as optional submodules.
* **Zero-CGO core (`CGO_ENABLED=0`)**: All Go modules, network transports, and cloud providers compile cleanly with `CGO_ENABLED=0`. Native DSP, Opus wideband audio, SmartTurn v3.2 ML inference, and optional MoQ/Daily bridges execute with zero CGO via embedded WASM (`wazero`), pure-Go quantized ONNX runners, or `ebitengine/purego` dynamic FFI.
* **Contract-first interoperability**: Protobuf (`edition = "2023"`) + `buf` + Connect for cross-worker bus envelopes, Job RPC, and control surfaces; full RTVI v1.0 protocol support for web/mobile clients.
* **Deterministic concurrency testing**: First-class `go test -race`, `SimulatedClock`, and `pipeline.Harness` coverage across all runtime behaviors.

### 1.2 Scope Boundaries
* **Providers**: Complete first-party suite spanning OpenAI (Chat, Responses API, Whisper STT, ImageGen, TTS, Realtime WS), Anthropic, Google (Gemini SSE + Gemini Live WS), AWS (SigV4 Bedrock Converse, Polly TTS, Transcribe STT), Deepgram, Cartesia, ElevenLabs, Azure (TTS, STT, Azure AI Foundry Voice Live S2S WS), AssemblyAI, extended speech vendors (`speechextra`: Gladia, Soniox, Speechmatics, Fish Audio, MiniMax, Rime), and 15 OpenAI-compatible presets (`openaicompat`).
* **Local heavy ML**: Multi-billion-parameter local models (vLLM, Ollama, local Whisper servers) run outside the Go runtime and connect over standard HTTP/gRPC/WebSocket APIs.

### 1.3 Engineering Principles
1. **Bottom-up core**: Build self-contained core packages with `-race` coverage before higher layers.
2. **No CGO in Go**: Keep `CGO_ENABLED=0` across every Go module.
3. **Standalone modules**: Every one of the 14 Go modules is independently testable via `GOWORK=off go test -race ./...` and `GOWORK=off go mod tidy -diff`.
4. **Strict dependency direction**: Enforced by `depguard` in `.golangci.yml`. Core packages never import `transports/*`, `providers/*`, `cmd/*`, or `examples/*`; transports and providers never import each other.
5. **Observability as a first-class citizen**: Libraries use the OpenTelemetry API only (`otel`) plus `log/slog`; `cmd/` and `examples/` wire SDKs and exporters.

---

## 2. Technology Stack

| Layer | Choice | Rationale |
| :--- | :--- | :--- |
| **Primary Language** | **Go 1.27.5** | `iter.Seq`, `log/slog`, `testing/synctest`, `testing.B.Loop`, modern `net/http` routing |
| **Native Compute / DSP** | **Rust (Edition 2024)** + **Pure-Go ONNX** | SIMD audio DSP, 8kHz + 16kHz Silero VAD v5, Whisper Log-Mel, QDQ ONNX SmartTurn v3.2 |
| **WASM Runtime** | **`wazero`** (pure Go) | Zero-CGO execution of embedded Rust WASM modules with SIMD128 support |
| **Dynamic FFI (Optional)** | **`ebitengine/purego`** | Zero-CGO loading of `libopus` (48kHz Opus), `libpipego_smartturn` (`ort` ONNX Runtime), `libpipego_moq` (`moq-net` + `hang` + `moq-tokio`), and `libpipego_daily` (runtime `libdaily_core` WebRTC bridge) |
| **WebRTC / SRTP** | **Pion WebRTC v4** + **`pion/srtp/v3`** | Pure Go WebRTC (Opus/G.722/PCMA/PCMU + VP8 video + Trickle ICE) and SDES SRTP |
| **LiveKit / SIP / Daily / MoQ / WhatsApp / Avatars** | **`livekit/server-sdk-go/v2`**, **`emiago/sipgo`**, **`pion/rtp`**, Daily, MoQ, Meta Graph, Tavus/HeyGen/LemonSlice | Native Go real-time rooms, SIP/SRTP Digest Auth telephony, QUIC media objects, WhatsApp Business Calling, and lip-synced video avatars |
| **WebSocket** | **`coder/websocket`** | First-class `context.Context` and 8 telephony serializers (Twilio, Telnyx, Plivo, Vonage, Genesys, Exotel, Jambonz, Amazon Connect) |
| **Contracts & RPC** | **Protobuf (`edition = "2023"`) + `buf` + Connect** | Typed bus envelopes, Job RPC, UI payloads, and control APIs (`proto/`) |
| **Distributed Bus** | `AsyncQueueBus` (default); **NATS (Core + JetStream)**; **Valkey (`valkey-go`)**; **PostgreSQL PGMQ (`bus/pgmq`)** | Pluggable behind `WorkerBus` with durable visibility timeouts, UI channels, and K8s graceful draining |
| **Observability** | **OpenTelemetry API** + `log/slog` observers | Latency, TTFB, turn tracking, interruption metrics, and structured LLM/STT/Metrics/Debug log observers |
| **CLI & Config** | **Cobra** + Layered YAML/TOML/JSON/`PIPEGO_*` loader | `pipego init`, `pipego run`, `pipego serve`, `pipego eval`, `pipego list`, `pipego doctor`, `pipego version` |
| **Toolchain & Monorepo** | **`mise` + `Nx` + `golangci-lint v2` (`depguard`)** | Reproducible tool versions, incremental `affected` CI, strict module boundaries |

---

## 3. Go + Rust Hybrid Architecture

Go owns all concurrency, networking, pipeline orchestration, flows, transports, and cloud provider I/O. Every hybrid package puts Go at the package root and its Rust crate in `rust/`:

| Module | Responsibilities | Crates / Models | Integration |
| :--- | :--- | :--- | :--- |
| **`dsp/`** + **`dsp/rust/`** | Windowed-sinc resampling, RNNoise denoising (with automatic rate conversion), Silero VAD v5 (native 8kHz + 16kHz WASM + arbitrary-rate resampling) | `rubato`, `nnnoiseless`, `prost`, `silero_vad.onnx` (~2.2 MB) | Embedded WASM (`//go:embed`) via `wazero` + native 8kHz ONNX runner (`CGO_ENABLED=0`) |
| **`text/`** + **`text/rust/`** | Streaming sentence segmentation (abbreviations, decimals, CJK), Markdown stripping, expressive tag parsing, and 13 spoken TTS text transforms | `serde`, `serde_json` | Embedded WASM via `wazero` + pure-Go spoken text transform pipeline |
| **`smartturn/`** + **`smartturn/rust/`** | Whisper 80-bin Slaney Log-Mel spectrogram extraction, 8-second sliding audio buffer, SmartTurn v3.2 end-of-turn neural prediction, and remote HTTP analyzer | `rustfft`, `smart-turn-v3.2-cpu.onnx` (~8.3 MB) | Pure-Go QDQ ONNX engine (`CGO_ENABLED=0`, all OS/arch) + optional `ort`/`purego` native `cdylib` acceleration |
| **`transports/moq/`** + **`transports/moq/rust/`** | Standard MoQ-Lite / IETF MoQ + Hang protocol bridge (`catalog.json`, `audio/data`, `transcript.json.z` `Mode::Stream`, `seq`/`epoch` watermark) for direct `@pipecat-ai/moq-transport` interoperability | `moq-net`, `hang`, `moq-tokio`, `tokio` | Zero-CGO `ebitengine/purego` `cdylib` (`libpipego_moq.{dylib,so}`) loaded by `moq.NewNativeTransport` |
| **`transports/daily/`** + **`transports/daily/rust/`** | Runtime `libdaily_core` WebRTC room bridge (custom per-session audio/video tracks, participant renderers, RTVI `app-message`, transcription, recording, SIP dial-in/out & DTMF) for direct Pipecat `DailyTransport` interoperability | `libloading`, `serde_json` (loads `daily-co/daily-core-sdk` `libdaily_core` at runtime) | Zero-CGO `ebitengine/purego` `cdylib` (`libpipego_daily.{dylib,so}`) loaded by `daily.NewNativeTransport` |

---

## 4. Repository Layout & Dependency Direction

PipeGo organizes 14 Go modules in `go.work` — one lightweight root module (`github.com/greatacademy/pipego`) plus 13 isolated submodules (`[Submodule]`):

```text
pipego/
├── LICENSE  go.mod  go.work        # [Root Module] github.com/greatacademy/pipego
├── mise.toml  nx.json  package.json  pnpm-workspace.yaml  .golangci.yml
├── .github/workflows/ci.yml        # Full Go + Rust + native cdylib + buf CI pipeline
├── deploy/                         # Dockerfile (CGO_ENABLED=0) & K8s manifests
├── docs/                           # English primary (*.md) + Simplified Chinese (*.zh-CN.md)
│
├── proto/                          # [Root] Protobuf (edition 2023), buf config, generated types
├── frames/                         # [Root] Sealed Frame interface, multimodal/perception/VAD/IVR frames, AudioPool
├── pipeline/                       # [Root] Pipeline, BaseOutputTransport pacing, Clocks, Producer/Consumer, FileStorage, VideoInSampler, Delegation, Voicemail Gate, Security, Observers
├── bus/                            # [Root] WorkerBus, AsyncQueueBus, BridgeProcessor, UIChannel
│   ├── pgmq/                       # [Root] Durable PostgreSQL PGMQ distributed WorkerBus
│   ├── nats/                       # [Submodule] Primary distributed bus (NATS Core + JetStream, K8s Drain)
│   └── valkey/                     # [Submodule] Secondary distributed bus (Valkey Pub/Sub)
├── worker/                         # [Root] BaseWorker, PipelineWorker, Registry, Job RPC, WorkerRunner
├── audio/                          # [Root] Opus (purego), G.722, G.711 A/μ-law, Volume/AudioFilter, S3 SigV4 & DiskStreamRecorder, DTMF, VADController
├── classifiers/                    # [Root] LLM, Tone, Voice & 7 external Decision Classifiers
├── expressive/                     # [Root] PerceptionStore, Voice/Tone/Perception Readers, Policy & ToneTaggerProcessor
├── turns/                          # [Root] Full Start/Stop/Mute Strategy suite, SpeculationGate, EmptyUserTurnProcessor, TurnController
├── llm/                            # [Root] Context, ContextSummarizer, Word-Aligned AudioContextManager, Multimodal Vision/ImageGen, Streamable HTTP + Stdio MCP, Goal IVR, FIFO BaseTTS + TTSCache
├── flows/                          # [Root] Node/Global Tools, PostActions, ActionFunctions & Dynamic FlowManager
├── rtvi/                           # [Root] Full RTVI v1.0 protocol messages, Processor & Observer
├── otel/                           # [Root] OpenTelemetry API-only latency/TTFB/interruption observer
├── eval/                           # [Root] YAML scenarios, LLM Judge, Autonomous Persona RunSimulation, RunAudioScenario, EventMatcher
├── harness/                        # [Root] Generic Agent Harness contract, Mode A inline Processor, Mode B async Worker, RTVI `agent.*` bridge
│   └── pig/
│       ├── rpc/                    # [Root] PiG/Pi 1.9.0 JSONL RPC backend (stdio + `--listen` Unix socket, zero external deps)
│       ├── durable/                # [Submodule] In-process PiG Durable (`github.com/Pi-in-Go/PiG/durable`) over pure-Go SQLite/JSONL/Memory with crash-recoverable approvals & signals
│       └── embed/                  # [Submodule] In-process PiG (`github.com/Pi-in-Go/PiG/coding`) Go SDK with isolated AppHome, shared ModelRuntime & UIContext bridge
│
├── dsp/                            # [Submodule + dsp/rust/] rubato, nnnoiseless, 8kHz/16kHz Silero VAD v5 (WASM)
├── text/                           # [Submodule + text/rust/] SentenceSegmenter, Expressive, 13 Spoken TTS Transforms (WASM)
├── smartturn/                      # [Submodule + smartturn/rust/] Whisper Log-Mel + SmartTurn v3.2 TurnAnalyzer + HTTPAnalyzer
├── client/                         # [Submodule] Go RTVI + WebRTC/WebSocket client SDK
│
├── transports/
│   ├── websocket/                  # [Root] coder/websocket + RTVI/JSON + Pipecat Protobuf + 8 telephony serializers
│   ├── local/                      # [Root] In-memory stream + zero-CGO live microphone/speaker SystemAudioSession
│   ├── daily/                      # [Root + daily/rust/] Daily.co REST client + real Daily room WebRTC bridge (`libdaily_core` via `purego`)
│   ├── moq/                        # [Root + moq/rust/] MoQ stream framing + standard MoQ-Lite / Hang Rust bridge (`moq-net` + `hang` via `purego`)
│   ├── avatar/                     # [Root] Real-time lip-synced video avatar processors (Tavus, HeyGen, LemonSlice)
│   ├── webrtc/                     # [Submodule] Pion WebRTC v4 (Opus/G.722/PCMA/PCMU + Video + Trickle ICE + DataChannel + Debug UI)
│   ├── whatsapp/                   # [Submodule] Meta WhatsApp Business Calling webhook, HMAC verification, Graph API & WebRTC bridge
│   ├── livekit/                    # [Submodule] LiveKit Go SDK v2 (wideband audio, video tracks, paced output)
│   └── sip/                        # [Submodule] sipgo + pion/rtp + pion/srtp/v3 (G.722/PCMA/PCMU, SDES SRTP, Digest REGISTER, Outbound INVITE, RFC2833)
│
├── providers/                      # [Root] All 11 pure-HTTP/WS AI provider packages
│   ├── openai/                     # Chat streaming + Responses API (/v1/responses) + tools, Whisper STT, ImageGen, sentence TTS, Realtime WS
│   ├── anthropic/                  # Claude Messages streaming + tools
│   ├── google/                     # Gemini SSE streaming + multimodal Gemini Live WS with tool loop
│   ├── aws/                        # Zero-SDK SigV4 Bedrock Converse LLM, Polly TTS & Transcribe STT
│   ├── deepgram/                   # Streaming WS STT + Aura TTS
│   ├── cartesia/                   # Low-latency WS TTS with native word timestamps
│   ├── elevenlabs/                 # Stream-input WS TTS with character-to-word alignment timestamps
│   ├── azure/                      # Azure Speech REST SSML TTS, Conversation WAV STT & Azure AI Foundry Voice Live S2S WS
│   ├── assemblyai/                 # Streaming WS STT
│   ├── speechextra/                # Gladia, Soniox & Speechmatics STT; Fish Audio, MiniMax & Rime TTS
│   └── openaicompat/               # 15 OpenAI-compatible presets (Groq + GroqWhisper, DeepSeek, Ollama, OpenRouter, xAI, Mistral, Together, Cerebras, Fireworks, Qwen, SambaNova, Perplexity, Nebius, Novita, Baseten)
│
├── cmd/
│   └── pipego/                     # [Submodule] CLI (init, run, serve, eval, list, doctor, version)
│
├── tools/
│   ├── nx-go/                      # Nx Go module inference plugin
│   └── nx-cargo/                   # Nx Cargo workspace plugin
│
└── examples/                       # [Submodule] 20 runnable reference applications
```

### Dependency Rules (Enforced by `depguard`)
* `frames/` depends only on the Go standard library and `proto/`.
* Core packages never import `transports/*`, `providers/*`, `cmd/*`, or `examples/*`.
* `transports/*` and `providers/*` never import each other, `cmd/*`, or `examples/*`.
* Only `cmd/*` and `examples/*` wire concrete transports, providers, and OTel SDKs/exporters.

---

## 5. Core Runtime Architecture

### 5.1 Real-Time Output Pacing & Word-Aligned Interruption Truncation
* Every real-time transport (`webrtc`, `livekit`, `sip`, `daily`, `moq`) embeds `pipeline.BaseOutputTransport`, pacing outbound audio at 20ms intervals, tracking exact `PlayedDuration()`, emitting `BotStartedSpeakingFrame` / `BotStoppedSpeakingFrame` on true playback boundaries, and atomically flushing unplayed audio queues upon `InterruptionFrame`.
* TTS services (`BaseTTSService`, Cartesia, ElevenLabs, OpenAI, Polly, Fish/MiniMax/Rime) emit `TTSWordTimestampsFrame`; `llm.AssistantAggregator` (`WithPlayedDurationSource`) truncates interrupted assistant messages in `llm.Context` to strictly the words actually heard by the user before barge-in.

### 5.2 Classifiers, Expressive Voice & Speculative Turn Management
* `classifiers/` provides acoustic (`VoiceClassifier`), lexical (`ToneClassifier`), `LLMClassifier`, and 7 external decision endpoints; `expressive/` maintains live paralinguistic state in `PerceptionStore` and enforces cooldown-governed expressive voice markup via `ToneTaggerProcessor`.
* `turns/` coordinates `VADController` (including dynamic `VADParamsUpdateFrame` updates during IVR navigation), SmartTurn v3.2, `EagerUserTurnStopStrategy` + in-band `SpeculationGate` buffering, `LLMTurnCompletionStopStrategy`, `WakePhraseStartStrategy`, and `EmptyUserTurnProcessor`.

### 5.3 CLI Home Directory (`$PIPEGO_HOME`), Embedded Agent Harness & Layered Configuration
* Scoped strictly to `cmd/pipego` (core library packages never depend on implicit global home state), the CLI resolves its home directory in order: `--home <path>` > `PIPEGO_HOME` > `$XDG_CONFIG_HOME/pipego` > `~/.pipego`.
* Directories under `$PIPEGO_HOME` are created **lazily** with `0700` permissions when writing cache or opt-in data; read-only commands (`version`, `list`, `eval smoke`, `agent sessions`) never create directories on disk, and `pipego doctor` stores any extracted SmartTurn native cache under `$PIPEGO_HOME/cache/native`.
* Five-bucket layout:
  * `config.{yaml,yml,toml,json}` — global non-secret default `BotConfig`, layered as `Defaults < Global Config < Project Config (--config) < PIPEGO_* Env < CLI Flags` (skippable via `--no-global-config` or `PIPEGO_NO_GLOBAL_CONFIG=1`).
  * `models/` & `models/lib/` — auto-discovered ONNX weights (`smart-turn-v3.2-cpu.onnx`) and optional native shared libraries (`libpipego_smartturn`, `libpipego_moq`, `libpipego_daily`, `libdaily_core`), inspected by `pipego doctor`.
  * `cache/` — rebuildable runtime cache (e.g. extracted SmartTurn native libraries).
  * `data/{recordings,uploads,evals}/` — privacy-by-default opt-in storage enabled explicitly via `--record` / `record_dir: auto`, `--uploads` / `uploads_dir: auto`, or `pipego eval run --save-reports auto`.
  * `agent/`, `agent/sessions/` & `agent/durable/` — isolated PiG embedded agent directory (`auth.json`, `models.json`, `sessions/`, and durable SQLite/JSONL store `durable/state.db`) shared cleanly across `pig-embed` and `pig-durable`. Run `pipego serve --harness pig-embed|pig-durable|pig-rpc` in `inline` (Mode A) or `worker` (Mode B) mode, and manage credentials, sessions, parked durable approvals, or full PiG CLI via `pipego agent login|logout|auth|sessions|approvals|approve|deny|pig`.

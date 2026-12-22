# PipeGo Architecture Blueprint

> English | [简体中文](architecture.zh-CN.md)

> Related: [Pipecat Parity Matrix](pipecat-parity.md) · [LiveKit & LiveKit Agents Inspirations](livekit-inspirations.md) · [AGENTS.md](../AGENTS.md)

> PipeGo is an open-source, high-concurrency, low-latency Go framework and runtime for real-time voice and multimodal conversational AI agents. Inspired by [Pipecat](https://github.com/pipecat-ai/pipecat) and modeled on the multi-module engineering conventions of `tanvo`, PipeGo implements the complete modern real-time agent architecture on a **Go (`CGO_ENABLED=0`) + targeted Rust** stack.

---

## 1. Positioning and Principles

### 1.1 Goals
* **Production-grade real-time concurrency**: Support hundreds to thousands of concurrent full-duplex audio/video sessions per node with predictable P99 latency, minimal GC jitter, and zero GIL contention.
* **Complete core framework parity**: Implement every modern real-time voice/multimodal subsystem—frames, bidirectional priority pipelines, clocks, producer/consumer side-channels, video samplers, predictive delegation, voicemail gating, security guards, filters, service switchers, observers, workers, bus (Local/NATS/Valkey/PGMQ + UI channels), registry, job RPC, audio DSP/codecs/mixing/S3 recording/DTMF, classifiers, expressive perception & tone tagging, turn strategies/muting/idle/eager speculation, structured conversation flows, streaming text/13 TTS transforms, RTVI v1.0, autonomous persona & audio evals, and CLI/runner.
* **Go-first SDK ergonomics**: Idiomatic Go APIs using interfaces, functional options, `context.Context`, and generics.
* **Modular, zero-bloat consumption**: Every core library, transport, and AI provider is an independent Go module in `go.work`. Users import only the transports and providers they need.
* **Zero-CGO core (`CGO_ENABLED=0`)**: All Go modules, network transports, and cloud providers compile cleanly with `CGO_ENABLED=0`. Native DSP, Opus wideband audio, and SmartTurn v3.2 ML inference execute with zero CGO via embedded WASM (`wazero`), pure-Go quantized ONNX runners, or `ebitengine/purego` dynamic FFI.
* **Contract-first interoperability**: Protobuf (`edition = "2023"`) + `buf` + Connect for cross-worker bus envelopes, Job RPC, and control surfaces; full RTVI v1.0 protocol support for web/mobile clients.
* **Deterministic concurrency testing**: First-class `go test -race`, `SimulatedClock`, and `pipeline.Harness` coverage across all runtime behaviors.

### 1.2 Scope Boundaries
* **Providers**: Complete first-party suite spanning OpenAI (Chat, Whisper STT, ImageGen, TTS, Realtime WS), Anthropic, Google (Gemini SSE + Gemini Live WS), AWS (SigV4 Bedrock Converse, Polly TTS, Transcribe STT), Deepgram, Cartesia, ElevenLabs, Azure (TTS + STT), AssemblyAI, extended speech vendors (`speechextra`: Gladia, Soniox, Speechmatics, Fish Audio, MiniMax, Rime), and 15 OpenAI-compatible presets (`openaicompat`).
* **Local heavy ML**: Multi-billion-parameter local models (vLLM, Ollama, local Whisper servers) run outside the Go runtime and connect over standard HTTP/gRPC/WebSocket APIs.

### 1.3 Engineering Principles
1. **Bottom-up core**: Build self-contained core libraries with `-race` coverage before higher layers.
2. **No CGO in Go**: Keep `CGO_ENABLED=0` across every Go module.
3. **Standalone modules**: Every module under `libs/` (including `libs/transports/` and `libs/providers/`), `apps/`, `tools/`, and `examples/` is independently testable via `GOWORK=off go test -race ./...`.
4. **Strict dependency direction**: Enforced by `depguard` in `.golangci.yml`. Core `libs/*` never import `libs/transports/*`, `libs/providers/*`, `apps/*`, or `examples/*`; transports and providers never import each other.
5. **Observability as a first-class citizen**: Libraries use the OpenTelemetry API only (`libs/otel`) plus `log/slog`; applications wire SDKs and exporters.

---

## 2. Technology Stack

| Layer | Choice | Rationale |
| :--- | :--- | :--- |
| **Primary Language** | **Go 1.27** | `iter.Seq`, `log/slog`, `testing/synctest`, `testing.B.Loop`, modern `net/http` routing |
| **Native Compute / DSP** | **Rust (Edition 2024)** + **Pure-Go ONNX** | SIMD audio DSP, 8kHz + 16kHz Silero VAD v5, Whisper Log-Mel, QDQ ONNX SmartTurn v3.2 |
| **WASM Runtime** | **`wazero`** (pure Go) | Zero-CGO execution of embedded Rust WASM modules with SIMD128 support |
| **Dynamic FFI (Optional)** | **`ebitengine/purego`** | Zero-CGO loading of `libopus` (48kHz Opus), `libpipego_smartturn` (`ort` ONNX Runtime), `libpipego_moq` (`moq-net` + `hang` + `moq-tokio`), and `libpipego_daily` (runtime `libdaily_core` WebRTC bridge) |
| **WebRTC / SRTP** | **Pion WebRTC v4** + **`pion/srtp/v3`** | Pure Go WebRTC (Opus/G.722/PCMA/PCMU + VP8 video + Trickle ICE) and SDES SRTP |
| **LiveKit / SIP / Daily / MoQ / WhatsApp / Avatars** | **`livekit/server-sdk-go/v2`**, **`emiago/sipgo`**, **`pion/rtp`**, Daily, MoQ, Meta Graph, Tavus/HeyGen/LemonSlice | Native Go real-time rooms, SIP/SRTP Digest Auth telephony, QUIC media objects, WhatsApp Business Calling, and lip-synced video avatars |
| **WebSocket** | **`coder/websocket`** | First-class `context.Context` and 8 telephony serializers (Twilio, Telnyx, Plivo, Vonage, Genesys, Exotel, Jambonz, Amazon Connect) |
| **Contracts & RPC** | **Protobuf (`edition = "2023"`) + `buf` + Connect** | Typed bus envelopes, Job RPC, UI payloads, and control APIs (`libs/proto`) |
| **Distributed Bus** | `AsyncQueueBus` (default); **NATS (Core + JetStream)**; **Valkey (`valkey-go`)**; **PostgreSQL PGMQ (`libs/bus/pgmq`)** | Pluggable behind `WorkerBus` with durable visibility timeouts, UI channels, and K8s graceful draining |
| **Observability** | **OpenTelemetry API** + `log/slog` observers | Latency, TTFB, turn tracking, interruption metrics, and structured LLM/STT/Metrics/Debug log observers |
| **CLI & Config** | **Cobra** + Layered YAML/TOML/JSON/`PIPEGO_*` loader | `pipego init`, `pipego run`, `pipego serve`, `pipego eval`, `pipego list`, `pipego doctor`, `pipego version` |
| **Toolchain & Monorepo** | **`mise` + `Nx` + `golangci-lint v2` (`depguard`)** | Reproducible tool versions, incremental `affected` CI, strict module boundaries |

---

## 3. Go + Rust Hybrid Architecture

Go owns all concurrency, networking, pipeline orchestration, flows, transports, and cloud provider I/O. Rust and pure-Go tensor kernels power deterministic signal processing and turn inference:

| Module | Responsibilities | Crates / Models | Integration |
| :--- | :--- | :--- | :--- |
| **`libs/dsp`** | Windowed-sinc resampling, RNNoise denoising (with automatic rate conversion), Silero VAD v5 (native 8kHz + 16kHz WASM + arbitrary-rate resampling) | `rubato`, `nnnoiseless`, `prost`, `silero_vad.onnx` (~2.2 MB) | Embedded WASM (`//go:embed`) via `wazero` + native 8kHz ONNX runner (`CGO_ENABLED=0`) |
| **`libs/text`** | Streaming sentence segmentation (abbreviations, decimals, CJK), Markdown stripping, expressive tag parsing, and 13 spoken TTS text transforms | `serde`, `serde_json` | Embedded WASM via `wazero` + pure-Go spoken text transform pipeline |
| **`libs/smartturn`** | Whisper 80-bin Slaney Log-Mel spectrogram extraction, 8-second sliding audio buffer, SmartTurn v3.2 end-of-turn neural prediction, and remote HTTP analyzer | `rustfft`, `smart-turn-v3.2-cpu.onnx` (~8.3 MB) | Pure-Go QDQ ONNX engine (`CGO_ENABLED=0`, all OS/arch) + optional `ort`/`purego` native `cdylib` acceleration |
| **`libs/transports/moq/rust`** | Standard MoQ-Lite / IETF MoQ + Hang protocol bridge (`catalog.json`, `audio/data`, `transcript.json.z` `Mode::Stream`, `seq`/`epoch` watermark) for direct `@pipecat-ai/moq-transport` interoperability | `moq-net`, `hang`, `moq-tokio`, `tokio` | Zero-CGO `ebitengine/purego` `cdylib` (`libpipego_moq.{dylib,so}`) loaded by `moq.NewNativeTransport` |
| **`libs/transports/daily/rust`** | Runtime `libdaily_core` WebRTC room bridge (custom per-session audio/video tracks, participant renderers, RTVI `app-message`, transcription, recording, SIP dial-in/out & DTMF) for direct Pipecat `DailyTransport` interoperability | `libloading`, `serde_json` (loads `daily-co/daily-core-sdk` `libdaily_core` at runtime) | Zero-CGO `ebitengine/purego` `cdylib` (`libpipego_daily.{dylib,so}`) loaded by `daily.NewNativeTransport` |

---

## 4. Repository Layout & Dependency Direction

Every Go module uses `github.com/greatacademy/pipego/<dir>` and declares in-repo dependencies in both `go.work` and local `go.mod` (`require` + relative `replace`) so `GOWORK=off go mod tidy` works standalone:

```text
pipego/
├── LICENSE  go.work
├── mise.toml  nx.json  package.json  pnpm-workspace.yaml  .golangci.yml
├── .github/workflows/ci.yml        # Full Go + Rust + SmartTurn .so + buf CI pipeline
├── deploy/                         # Dockerfile (CGO_ENABLED=0) & K8s manifests
├── docs/                           # English primary (*.md) + Simplified Chinese (*.zh-CN.md)
│
├── libs/                           # All reusable SDK modules
│   ├── proto/                      # [Go] Protobuf (edition 2023), buf config, generated types
│   ├── frames/                     # [Go] Sealed Frame interface, multimodal/perception/VAD/IVR frames, AudioPool
│   ├── pipeline/                   # [Go] Pipeline, BaseOutputTransport pacing, Clocks, Producer/Consumer, FileStorage, VideoInSampler, Delegation, Voicemail Gate, Security, Observers
│   ├── bus/                        # [Go] WorkerBus, AsyncQueueBus, BridgeProcessor, UIChannel
│   │   ├── nats/                   # [Go] Primary distributed bus (NATS Core + JetStream, K8s Drain)
│   │   ├── valkey/                 # [Go] Secondary distributed bus (Valkey Pub/Sub)
│   │   └── pgmq/                   # [Go] Durable PostgreSQL PGMQ distributed WorkerBus
│   ├── worker/                     # [Go] BaseWorker, PipelineWorker, Registry, Job RPC, WorkerRunner
│   ├── audio/                      # [Go] Opus (purego), G.722, G.711 A/μ-law, Volume/AudioFilter, S3 SigV4 & DiskStreamRecorder, DTMF, VADController
│   ├── dsp/                        # [Rust → WASM + Go host] rubato, nnnoiseless, 8kHz/16kHz Silero VAD v5
│   ├── text/                       # [Rust → WASM + Go host] SentenceSegmenter, Expressive, 13 Spoken TTS Transforms
│   ├── smartturn/                  # [Rust + Pure-Go ONNX] Whisper Log-Mel + SmartTurn v3.2 TurnAnalyzer + HTTPAnalyzer
│   ├── classifiers/                # [Go] LLM, Tone, Voice & 7 external Decision Classifiers
│   ├── expressive/                 # [Go] PerceptionStore, Voice/Tone/Perception Readers, Policy & ToneTaggerProcessor
│   ├── turns/                      # [Go] Full Start/Stop/Mute Strategy suite, SpeculationGate, EmptyUserTurnProcessor, TurnController
│   ├── llm/                        # [Go] Context, ContextSummarizer, Word-Aligned AudioContextManager, Multimodal Vision/ImageGen, Streamable HTTP + Stdio MCP, Goal IVR, FIFO BaseTTS + TTSCache
│   ├── flows/                      # [Go] Node/Global Tools, PostActions, ActionFunctions & Dynamic FlowManager
│   ├── rtvi/                       # [Go] Full RTVI v1.0 protocol messages, Processor & Observer
│   ├── otel/                       # [Go] OpenTelemetry API-only latency/TTFB/interruption observer
│   ├── eval/                       # [Go] YAML scenarios, LLM Judge, Autonomous Persona RunSimulation, RunAudioScenario, EventMatcher
│   ├── transports/                 # Independent transport Go modules
│   │   ├── websocket/              # coder/websocket + RTVI/JSON + Pipecat Protobuf + 8 telephony serializers
│   │   ├── webrtc/                 # Pion WebRTC v4 (Opus/G.722/PCMA/PCMU + Video + Trickle ICE + DataChannel ping/trackStatus/peerLeft + Debug UI)
│   │   ├── livekit/                # LiveKit Go SDK v2 (wideband audio, video tracks, paced output)
│   │   ├── sip/                    # sipgo + pion/rtp + pion/srtp/v3 (G.722/PCMA/PCMU, SDES SRTP, Digest REGISTER, Outbound INVITE, RFC2833)
│   │   ├── local/                  # In-memory stream + zero-CGO live microphone/speaker SystemAudioSession
│   │   ├── daily/                  # Daily.co REST client + real Daily room WebRTC bridge (`libdaily_core` via `purego`)
│   │   ├── moq/                    # MoQ stream framing + standard MoQ-Lite / Hang Rust bridge (`moq-net` + `hang` via `purego`)
│   │   ├── whatsapp/               # Meta WhatsApp Business Calling webhook, HMAC verification, Graph API & WebRTC bridge
│   │   └── avatar/                 # Real-time lip-synced video avatar processors (Tavus, HeyGen, LemonSlice)
│   └── providers/                  # Independent AI provider Go modules
│       ├── openai/                 # Chat streaming + Responses API (/v1/responses) + tools, Whisper STT, ImageGen, sentence TTS, Realtime WS
│       ├── anthropic/              # Claude Messages streaming + tools
│       ├── google/                 # Gemini SSE streaming + multimodal Gemini Live WS with tool loop
│       ├── aws/                    # Zero-SDK SigV4 Bedrock Converse LLM, Polly TTS & Transcribe STT
│       ├── deepgram/               # Streaming WS STT + Aura TTS
│       ├── cartesia/               # Low-latency WS TTS with native word timestamps
│       ├── elevenlabs/             # Stream-input WS TTS with character-to-word alignment timestamps
│       ├── azure/                  # Azure Speech REST SSML TTS, Conversation WAV STT & Azure AI Foundry Voice Live S2S WS
│       ├── assemblyai/             # Streaming WS STT
│       ├── speechextra/            # Gladia, Soniox & Speechmatics STT; Fish Audio, MiniMax & Rime TTS
│       └── openaicompat/           # 15 OpenAI-compatible presets (Groq + GroqWhisper, DeepSeek, Ollama, OpenRouter, xAI, Mistral, Together, Cerebras, Fireworks, Qwen, SambaNova, Perplexity, Nebius, Novita, Baseten)
│
├── apps/
│   └── pipego/                     # [Go] CLI (init, run, serve, eval, list, doctor, version)
│
├── tools/
│   ├── nx-go/                      # Nx Go module inference plugin
│   └── nx-cargo/                   # Nx Cargo workspace plugin
│
└── examples/                       # 7 runnable reference applications
```

### Dependency Rules (Enforced by `depguard`)
* `libs/frames` depends only on the Go standard library and `libs/proto`.
* Core `libs/*` never import `libs/transports/*`, `libs/providers/*`, `apps/*`, or `examples/*`.
* `libs/transports/*` and `libs/providers/*` never import each other, `apps/*`, or `examples/*`.
* Only `apps/*` and `examples/*` wire concrete transports, providers, and OTel SDKs/exporters.

---

## 5. Core Runtime Architecture

### 5.1 Real-Time Output Pacing & Word-Aligned Interruption Truncation
* Every real-time transport (`webrtc`, `livekit`, `sip`, `daily`, `moq`) embeds `pipeline.BaseOutputTransport`, pacing outbound audio at 20ms intervals, tracking exact `PlayedDuration()`, emitting `BotStartedSpeakingFrame` / `BotStoppedSpeakingFrame` on true playback boundaries, and atomically flushing unplayed audio queues upon `InterruptionFrame`.
* TTS services (`BaseTTSService`, Cartesia, ElevenLabs, OpenAI, Polly, Fish/MiniMax/Rime) emit `TTSWordTimestampsFrame`; `llm.AssistantAggregator` (`WithPlayedDurationSource`) truncates interrupted assistant messages in `llm.Context` to strictly the words actually heard by the user before barge-in.

### 5.2 Classifiers, Expressive Voice & Speculative Turn Management
* `libs/classifiers` provides acoustic (`VoiceClassifier`), lexical (`ToneClassifier`), `LLMClassifier`, and 7 external decision endpoints; `libs/expressive` maintains live paralinguistic state in `PerceptionStore` and enforces cooldown-governed expressive voice markup via `ToneTaggerProcessor`.
* `libs/turns` coordinates `VADController` (including dynamic `VADParamsUpdateFrame` updates during IVR navigation), SmartTurn v3.2, `EagerUserTurnStopStrategy` + in-band `SpeculationGate` buffering, `LLMTurnCompletionStopStrategy`, `WakePhraseStartStrategy`, and `EmptyUserTurnProcessor`.

# Changelog

All notable changes to Pipego will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [v0.3.1] - 2026-12-25

### Fixed
- **WebSocket Bot-Speaking Lifecycle (`transports/websocket`)**: Both `Transport` and `ClientTransport` output processors now emit `BotStartedSpeakingFrame` and `BotStoppedSpeakingFrame` both upstream and downstream based on estimated client audio playback duration plus configurable `WithStopThreshold` (default `200ms`), and cancel immediately on `InterruptionFrame` / `EndFrame`. This ensures `TurnController`'s `OnlyWhenBotSilent` (QuietVAD), CJK barge-in, mute strategies, `UserIdleController`, and `RTVIObserver` work reliably over WebSocket transports including bursty HTTP TTS providers.
- **SmartTurn x86_64 CI Parity Test (`smartturn`)**: Accounted for ONNX Runtime MLAS AVX2 `vpmaddubsw` 16-bit `u8s8` saturation drift on non-VNNI `amd64` CPUs while asserting identical `Complete` turn decisions and preserving strict `5e-3` tolerance on `arm64`.

## [v0.3.0] - 2026-12-25

### Added
- **5 New Cloud Speech Providers (Zero New Dependencies, Zero CGO)**:
  - **Cartesia Realtime STT** (`providers/cartesia/stt.go`): WebSocket streaming STT (`ink-whisper` default; `ink-2` / `ink-preview` with `%20`-encoded `Keyterms` capped at 100 terms / 1200 chars), keepalive ping, auto-reconnect, and interim/final transcription frames.
  - **ElevenLabs Realtime STT** (`providers/elevenlabs/stt.go`): WebSocket realtime STT (`scribe_v2_realtime`), supporting `Language`, `Keyterms`, `CommitStrategy` (`vad` / `manual` / `turn_prediction`), and `partial_transcript` / `committed_transcript` streaming.
  - **Soniox Realtime TTS** (`providers/speechextra/soniox_realtime.go`): WebSocket realtime TTS (`tts-rt-v2`, default voice `Bryce`), supporting `Language`, `TextTransform`, `ExpressionAdapter`, sentence streaming, and per-stream `InterruptionFrame` cancellation.
  - **Google Cloud STT v2** (`providers/google/stt.go`, `providers/google/auth.go`): Pure-stdlib RS256 Service Account JWT + OAuth2 token cache with lightweight HTTP/2 bidirectional gRPC streaming (`google.cloud.speech.v2.Speech/StreamingRecognize`), supporting `Location`, `Model` (`latest_long`), `Languages`, `PhraseSets` (resource names & inline boost phrases), and endless-streaming rotation.
  - **Google Cloud TTS** (`providers/google/tts.go`): Chirp 3 HD & standard voices (e.g. `cmn-CN-Chirp3-HD-Aoede`) backed by `llm.BaseTTSService`, with Service Account auth, regional `Location`, `TextTransform`, and automatic 44-byte WAV header stripping.
- **Realtime Streaming STT in `providers/speechextra`**:
  - Added `NewSonioxRealtimeSTT` (`stt-rt-v5` WebSocket streaming with `LanguageHints`, `ContextTerms`, interim + final tokens, and `finalize` on `UserStoppedSpeakingFrame`).
  - Added `NewSpeechmaticsRealtimeSTT` (`StartRecognition` WebSocket streaming with `AdditionalVocab`, `AddPartialTranscript`, and `AddTranscript`).
- **Turn Control, CJK Barge-In & Custom WebSocket Ergonomics**:
  - Added CJK-aware `turns.CountWords` (default for `MinWordsStartStrategy` and `TranscriptionStartStrategy`) plus optional `WordCounter func(string) int` hook.
  - Added `VADTurnStartStrategy.OnlyWhenBotSilent` / `NewQuietVADTurnStartStrategy()` and bidirectional bot-speaking tracking in `TurnController` (enabling VAD when silent + N-word transcription barge-in while speaking).
  - Added symmetric `ExternalUserTurnStartStrategy` alias pairing with `ExternalUserTurnStopStrategy` for push-to-talk, and `frames.OutputTransportMessageUrgentFrame` alias.

### Changed
- **Existing Cloud Speech Providers**:
  - `providers/deepgram`: Added `STTConfig.Keyterms` (with `url.Values` encoding preserving `Language: "multi"`); refactored `TTSService` onto `llm.BaseTTSService` for `TextTransform`, sentence aggregation, and interruption cancellation.
  - `providers/assemblyai`: Added `Model` (`speech_model`), `Language` (`language_code`), and `KeytermsPrompt` (`keyterms_prompt`) to `STTConfig`.
  - `providers/cartesia` & `providers/elevenlabs`: Added `Language` to `TTSConfig`.

## [v0.2.0] - 2026-12-23

### Added
- **Pi Agent Harness Layer (`harness/`, `harness/pi/rpc`, `harness/pi/embed`, `harness/pi/durable`)**:
  - Provider-neutral `harness/` orchestration in the root module (`Backend`, `Session`, `Event`, `UIRequest`/`UIResponse`, Mode A inline `Processor` with `steer`/`abort`/`follow_up` barge-in policies, Mode B fast-foreground + async `Worker` + 4 delegation tools, and bidirectional RTVI v1.0 `agent.*` `RTVIBridge`).
  - `harness/pi/rpc` (root module, zero external deps): Pi headless JSONL RPC backend supporting both stdio subprocesses and `--listen` Unix domain socket daemons.
  - `harness/pi/embed` (optional submodule, zero CGO): in-process Pi coding runtime with isolated monolithic `AppHome` directories, `Backend`-level shared `ModelRuntime` across concurrent sessions, interactive `UIContext` approval bridge, and persisted JSONL session listing.
  - `harness/pi/durable` (optional submodule, zero CGO): in-process Pi Durable runtime over pure-Go SQLite (`modernc.org/sqlite`), crash-recoverable JSONL, or Memory storage with `BeforeTool` `GateSleep` + `Signal` approvals that survive full process restarts.
  - Go client helpers in `client/agent.go` (`ParseAgentEvent`, `SteerAgent`, `ApproveAgentUI`, `ListAgentSessions`) and runnable reference app `examples/pi-voice-agent`.
- **CLI Home Directory (`PIPEGO_HOME`) & `pipego agent` Commands (`cmd/pipego`)**:
  - Layered home resolution (`--home` > `PIPEGO_HOME` > `$XDG_CONFIG_HOME/pipego` > `~/.pipego`) with 5-layer config loading (`Defaults < Global config < Project config < PIPEGO_* env < CLI flags`), lazy `0700` directory creation, opt-in `--record`/`--uploads`/`--save-reports auto`, and automatic model/native-lib discovery under `models/lib/`.
  - Integrated `--harness pi-embed|pi-durable|pi-rpc` (Mode A `inline` and Mode B `worker`) into `pipego serve` and `pipego run`.
  - Added `pipego agent login|logout|auth|sessions|approvals|approve|deny|pi` and enhanced `pipego list harness` & `pipego doctor`.
- **Dedicated Documentation**: Added bilingual [Pi Agent Harness Guide](docs/pi-harness.md) / [docs/pi-harness.zh-CN.md](docs/pi-harness.zh-CN.md).

### Changed
- Upgraded Go toolchain and all 15 Go modules to **Go `1.27.5`**.
- Standardized project capitalization to **Pipego** across code, docs, protobufs, and workflows.
- Updated GitHub Release matrix: removed `darwin/amd64` and added `windows_amd64` native Rust bridge builds (`pipego_smartturn.dll`, `pipego_moq.dll`, `pipego_daily.dll`).

## [v0.1.1] - 2026-12-22

### Fixed
- **Windows zero-CGO builds**: Added platform-specific `dlopen_{unix,windows}.go` helpers (`purego.Dlopen` on Unix, `syscall.LoadLibrary` on Windows) in `audio`, `smartturn`, `transports/daily`, and `transports/moq` so all modules and the `pipego` CLI cross-compile cleanly for `windows/amd64` with `CGO_ENABLED=0`.
- **CLI version detection**: `pipego version` now falls back to `debug.ReadBuildInfo().Main.Version` when installed via `go install github.com/greatacademy/pipego/cmd/pipego@v0.1.1` without `-ldflags`.
- **CI & Release pipelines**: Pinned `dtolnay/rust-toolchain@1.99` in `.github/workflows/{ci,release}.yml` to match `rust-toolchain.toml` and avoid parallel `rustup` installation races; added Windows cross-compile verification to CI; updated `scripts/release.sh push` to push the root semver tag separately so GitHub Actions reliably triggers the Release workflow.

## [v0.1.0] - 2026-12-22

Initial public release of **Pipego** — a high-concurrency, low-latency Go (`CGO_ENABLED=0`) + targeted Rust framework and runtime for real-time voice and multimodal conversational AI agents, inspired by Pipecat (`v1.19.0`) and LiveKit / LiveKit Agents (`v1.14.1` / `1.9.6`).

### Highlights

- **Idiomatic Go Root Layout (13 Go Modules, Zero CGO)**:
  - **Root module** (`github.com/greatacademy/pipego`, zero `replace` directives, 8 direct dependencies): core pipeline, frames, proto, audio, bus (`AsyncQueueBus` + `bus/pgmq`), worker, classifiers, expressive, turns, llm, flows, rtvi, otel, eval, all 11 AI providers, and lightweight transports (`websocket`, `local`, `daily`, `moq`, `avatar`).
  - **12 optional submodules**: `bus/nats`, `bus/valkey`, `transports/webrtc`, `transports/whatsapp`, `transports/livekit`, `transports/sip`, `client`, `dsp`, `text`, `smartturn`, `cmd/pipego`, and `examples` (19 runnable apps).
- **Core Runtime & Pipeline**:
  - Sealed typed `frames.Frame` hierarchy with `AudioPool` zero-copy buffer reuse and Protobuf (`edition = "2023"`) contracts (`proto/`).
  - Bidirectional priority `pipeline.Pipeline`, `ParallelPipeline`, `SyncParallelPipeline`, `ServiceSwitcher`, `Producer`/`Consumer` side-channels, `FileStorage`, `VideoInSampler`, predictive delegation, voicemail detection gate, SSRF/Origin/redaction security guards, and `BaseOutputTransport` 20ms audio pacing with atomic `InterruptionFrame` flushing.
  - Full observer suite: latency, TTFB, turn tracking, function call, error, speaking, startup timing, structured log observers, and API-only OpenTelemetry (`otel/`).
- **Distributed Workers & Bus**:
  - `BaseWorker`, `PipelineWorker`, `WorkerRegistry`, Job RPC, `WorkerRunner`, `WorkerHealth` K8s draining, and dispatch routing.
  - Pluggable `WorkerBus`: in-process `AsyncQueueBus`, NATS Core + JetStream (`bus/nats`), Valkey Pub/Sub (`bus/valkey`), and PostgreSQL PGMQ (`bus/pgmq`).
- **Audio, DSP, SmartTurn & Text (Go + Rust)**:
  - Codecs & audio (`audio/`): 48kHz Opus (`purego`), 16kHz G.722, G.711 A/μ-law, DTMF, `VADController`, `LoopMixer`, `BackgroundAudioPlayer`, disk & S3 SigV4 stream recording.
  - Embedded Rust WASM (`dsp/`, `text/`): `rubato` windowed-sinc resampling, `nnnoiseless` RNNoise denoising, native 8kHz/16kHz Silero VAD v5, streaming sentence segmentation, expressive markup parsing, and 13 spoken TTS text transforms.
  - Semantic end-of-turn (`smartturn/`): Whisper 80-bin Slaney Log-Mel + SmartTurn v3.2 pure-Go QDQ ONNX engine (zero CGO across all OS/arch) with optional `ort`/`purego` native `cdylib` acceleration (`smartturn/rust`).
- **Turn Management, LLM, Expressive & Flows**:
  - Full user turn start/stop/mute strategy suite, false-interruption pause/resume guard, `EagerUserTurnStopStrategy` + `SpeculationGate`, `EmptyUserTurnProcessor`, and dynamic `VADParamsUpdateFrame`.
  - `llm.Context`, `ContextSummarizer`, word-aligned interruption truncation, `BaseTTSService` + `TTSCache` + stream pacer, Streamable HTTP + Stdio MCP client, and goal-oriented IVR.
  - Paralinguistic classifiers (`classifiers/`), `expressive/` `PerceptionStore` + `ToneTaggerProcessor`, and dynamic `flows/` state machine.
- **Transports & Client SDK Interoperability**:
  - **WebRTC (`transports/webrtc`)**: Pion WebRTC v4 (Opus/G.722/PCMA/PCMU, VP8 video, Trickle ICE, Opus RED, Playout Delay, SmallWebRTC DataChannel `ping`/`trackStatus`/`peerLeft`, debug UI).
  - **WebSocket (`transports/websocket`)**: RTVI JSON, Pipecat Protobuf serializer, and 8 cloud telephony serializers (Twilio, Telnyx, Plivo, Vonage, Genesys, Exotel, Jambonz, Amazon Connect).
  - **LiveKit (`transports/livekit`)**, **SIP/SRTP (`transports/sip`)**, **WhatsApp Business Calling (`transports/whatsapp`)**, **Local (`transports/local`)**, and **Video Avatars (`transports/avatar`: Tavus, HeyGen, LemonSlice)**.
  - **Daily (`transports/daily` + `daily/rust`)**: Daily REST client + zero-CGO `purego` runtime `libdaily_core` WebRTC bridge.
  - **MoQ (`transports/moq` + `moq/rust`)**: Standard MoQ-Lite / Hang Rust bridge (`moq-net` + `hang` via `purego`) compatible with `@pipecat-ai/moq-transport`.
  - **RTVI v1.0 (`rtvi/`) & `/start` Protocol**: Direct compatibility with official Pipecat JS, React, React Native, iOS, Android, and C++ SDKs plus Pipego's Go `client/`.
- **AI Providers (11 Packages in Root Module)**:
  - OpenAI (Chat, Responses API `/v1/responses`, Whisper STT, ImageGen, TTS, Realtime WS), Anthropic, Google (Gemini SSE + Gemini Live WS), AWS (zero-SDK SigV4 Bedrock Converse, Polly, Transcribe), Deepgram, Cartesia, ElevenLabs, Azure (Speech TTS/STT + Azure AI Foundry Voice Live S2S WS), AssemblyAI, `speechextra` (Gladia, Soniox, Speechmatics, Fish Audio, MiniMax, Rime), and `openaicompat` (15 presets).
- **CLI & Behavioral Evals (`cmd/pipego`, `eval/`)**:
  - `pipego init [quickstart]`, `run`, `serve` (with `/start`, `/sessions/{id}/api/offer`, `/sessions/{id}/files`, `/ws`, `/healthz`, `/readyz`), `eval {run,suite,judge,smoke}`, `list`, `doctor`, and `version`.

### Installation

```bash
# Core framework + all 11 AI providers + WebSocket/Daily/MoQ/Local/Avatar transports
go get github.com/greatacademy/pipego@v0.1.0

# Optional submodules (pick only what you need)
go get github.com/greatacademy/pipego/transports/webrtc@v0.1.0
go get github.com/greatacademy/pipego/transports/livekit@v0.1.0
go get github.com/greatacademy/pipego/dsp@v0.1.0
go get github.com/greatacademy/pipego/smartturn@v0.1.0

# Install CLI binary
go install github.com/greatacademy/pipego/cmd/pipego@v0.1.0
```

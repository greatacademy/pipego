# Pipecat → PipeGo Feature & Test Parity

> English | [简体中文](parity.zh-CN.md)

> Related: [Architecture Blueprint](architecture.md) · [AGENTS.md](../AGENTS.md)

This document tracks the rewrite and porting progress from upstream [Pipecat](https://github.com/pipecat-ai/pipecat) (`~/Code/frameworks/pipecat`) to **PipeGo**.

Because PipeGo is a greenfield project:
* **No legacy compatibility**: Deprecated Pipecat APIs (`PipelineTask`, `PipelineRunner`, `push_interruption_task_frame_and_wait`, legacy `OpenAILLMContext` shims, deprecated transport/service kwargs, etc.) are intentionally omitted.
* **Idiomatic Go + Rust rewrite**: Core architecture and semantics are preserved, while APIs use idiomatic Go (`context.Context`, interfaces, functional options, `testing/synctest`) and targeted Rust WASM (`wazero`).
* **Test porting**: Non-deprecated Pipecat test cases are ported into Go/Rust unit tests (recording `// source: tests/<file>.py` comments where applicable).

---

## 1. Intentionally Excluded Legacy / Non-Goal Items

| Upstream Area | Reason Excluded |
| :--- | :--- |
| `PipelineTask`, `PipelineRunner`, `pipeline_task` | Deprecated in Pipecat 1.3.0; replaced by `PipelineWorker` and `WorkerRunner`. |
| `push_interruption_task_frame_and_wait` | Deprecated; replaced by `BroadcastInterruption(ctx)`. |
| `test_deprecation_markers.py`, `test_text_type_deprecations.py`, `test_adapters_llm_shims.py` | Legacy Python deprecation shims. |
| In-process PyTorch / Transformers / MLX / FunASR / Kokoro / Moondream | Non-goal for Go runtime; connect via external HTTP/gRPC inference servers. |
| `PgmqBus` (`pipecat.bus.network.pgmq`) | Replaced by NATS (primary) and Valkey (secondary) for low-latency K8s deployments. |
| Niche / legacy providers beyond core golden set | Added on demand as independent modules under `libs/providers/*`. |

---

## 2. Subsystem & Test Parity Matrix

Status legend: `Done` (implemented + tested), `Partial` (core implemented, additional upstream tests pending), `Planned` (scheduled in roadmap).

| Pipecat Subsystem | PipeGo Module | Status | Upstream Reference Tests | Ported PipeGo Tests |
| :--- | :--- | :--- | :--- | :--- |
| **Frames** (`frames/frames.py`) | `libs/frames` | Done | `test_frames_interruptible.py`, `test_frames_input_output.py` | `libs/frames/frame_test.go`, `libs/frames/parity_test.go` |
| **Pipeline & Processors** (`pipeline/`, `processors/`) | `libs/pipeline` | Done | `test_frame_processor.py`, `test_frame_queue.py`, `test_parallel_pipeline.py`, `test_run_test.py` | `libs/pipeline/pipeline_test.go`, `libs/pipeline/parity_test.go` |
| **Worker Bus (In-Process)** (`bus/local/`) | `libs/bus` | Done | `test_bus.py`, `test_bridge_processor.py` | `libs/bus/bus_test.go` |
| **Workers, Registry & Jobs** (`workers/`, `registry/`) | `libs/worker` | Done | `test_base_worker.py`, `test_runner.py`, `test_worker_observer.py` | `libs/worker/worker_test.go` |
| **Audio Utilities & VAD Controller** (`audio/`) | `libs/audio` | Done | `test_g711.py`, `test_dtmf_utils.py`, `test_audio_utils.py`, `test_vad_controller.py` | `libs/audio/audio_test.go`, `libs/audio/parity_test.go` |
| **Rust WASM DSP & Silero VAD** (`audio/resamplers`, `audio/filters/rnnoise`, `audio/vad/silero.py`) | `libs/dsp` + `libs/dsp/go` | Done | `test_silero_vad.py`, `test_sinc_resampler.py`, `test_filters.py` | `libs/dsp/tests/dsp_test.rs`, `libs/dsp/go/dsp_test.go` |
| **User Turn Strategies** (`turns/`) | `libs/turns` | Done | `test_user_turn_controller.py`, `test_user_turn_start_strategy.py`, `test_user_turn_stop_strategy.py` | `libs/turns/controller_test.go` |
| **LLM Context, Tools & Aggregators** (`processors/aggregators/`, `adapters/llm/`) | `libs/llm` | Done | `test_context_aggregators_universal.py`, `test_aggregators.py`, `test_function_calling_adapters.py` | `libs/llm/llm_test.go`, `libs/llm/parity_test.go` |
| **RTVI Protocol** (`processors/frameworks/rtvi/`) | `libs/rtvi` | Done | `test_rtvi_processor.py`, `test_rtvi_observer_pushes.py`, `test_rtvi_observer_speaker.py`, `test_rtvi_observer_metrics.py` | `libs/rtvi/rtvi_test.go`, `libs/rtvi/parity_test.go` |
| **WebSocket & Telephony Serializers** (`transports/websocket/`, `serializers/`) | `libs/transports/websocket` | Done | `test_websocket_transport.py`, `test_twilio_serializer.py`, `test_telnyx_serializer.py`, `test_plivo_serializer.py` | `libs/transports/websocket/websocket_test.go` |
| **WebRTC (Pion v4)** (`transports/smallwebrtc/`) | `libs/transports/webrtc` | Done | `test_smallwebrtc_transport.py`, `test_smallwebrtc_request_handler.py` | `libs/transports/webrtc/webrtc_test.go` |
| **LiveKit Transport** (`transports/livekit/`) | `libs/transports/livekit` | Done | `test_livekit_transport.py` | `libs/transports/livekit/livekit_test.go` |
| **SIP Transport** (`transports/sip/`) | `libs/transports/sip` | Done | `test_sip_transport.py`, `test_sip_connection.py` | `libs/transports/sip/sip_test.go` |
| **OpenAI Provider** (`services/openai/`) | `libs/providers/openai` | Done | `test_openai_llm.py`, `test_openai_realtime.py`, `test_openai_tts.py` | `libs/providers/openai/openai_test.go` |
| **Anthropic Provider** (`services/anthropic/`) | `libs/providers/anthropic` | Done | `test_anthropic_llm_context_conversion.py`, `test_anthropic_stop_reason.py` | `libs/providers/anthropic/anthropic_test.go` |
| **Google Gemini Provider** (`services/google/`) | `libs/providers/google` | Done | `test_google_llm.py`, `test_gemini_live.py` | `libs/providers/google/google_test.go` |
| **Deepgram Provider** (`services/deepgram/`) | `libs/providers/deepgram` | Done | `test_deepgram_stt.py`, `test_deepgram_tts.py` | `libs/providers/deepgram/deepgram_test.go` |
| **Cartesia & ElevenLabs Providers** (`services/cartesia/`, `services/elevenlabs/`) | `libs/providers/cartesia`, `libs/providers/elevenlabs` | Done | `test_cartesia_tts.py`, `test_elevenlabs_tts.py` | `libs/providers/cartesia/cartesia_test.go`, `libs/providers/elevenlabs/elevenlabs_test.go` |
| **Streaming Text & Expression Parser** (`utils/text/`, `expressive/`) | `libs/text` + `libs/text/go` | Done | `test_simple_text_aggregator.py`, `test_english_sentence_aggregation.py`, `test_tagged_llm_text_parser.py` | `libs/text/tests/text_test.rs`, `libs/text/go/text_test.go` |
| **SmartTurn v3 Analyzer** (`audio/turn/smart_turn/`) | `libs/smartturn` + `libs/smartturn/go` | Done | `test_base_smart_turn_buffer.py` | `libs/smartturn/tests/smartturn_test.rs`, `libs/smartturn/go/smartturn_test.go` |
| **Distributed Bus (NATS / Valkey)** (`bus/network/`) | `libs/bus/nats`, `libs/bus/valkey` | Done | `test_bus_network.py` | `libs/bus/nats/nats_test.go`, `libs/bus/valkey/valkey_test.go` |
| **OpenTelemetry Latency Observer** (`utils/tracing/`) | `libs/otel` | Done | `test_ttfb_metrics.py`, `test_tracing_context.py` | `libs/otel/observer_test.go` |
| **Behavioral Evals** (`evals/`) | `libs/eval` | Done | `test_evals_scenario.py`, `test_evals_judge.py`, `test_evals_session.py` | `libs/eval/eval_test.go` |
| **CLI, Runner & Examples** (`cli/`, `runner/`, `examples/`) | `apps/pipego`, `examples/voice-bot`, `examples/multi-worker` | Done | `test_runner_run.py` | `apps/pipego/main_test.go` |

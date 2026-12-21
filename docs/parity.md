# Pipecat → PipeGo Feature & Test Parity

> English | [简体中文](parity.zh-CN.md)

> Related: [Architecture Blueprint](architecture.md) · [AGENTS.md](../AGENTS.md)

This matrix tracks complete subsystem and unit-test parity between upstream [Pipecat](https://github.com/pipecat-ai/pipecat) and **PipeGo**.

Status legend:
* `Done`: Full subsystem semantics implemented and upstream unit tests ported.
* `Partial`: Core implemented; additional subsystem components or upstream tests remaining.
* `Planned`: Scheduled for implementation.

| Subsystem | PipeGo Module | Status | Upstream Reference Tests | PipeGo Tests |
| :--- | :--- | :--- | :--- | :--- |
| **Protobuf Contracts** (`frames/frames.proto`, bus/control RPC) | `libs/proto` | Done | `test_bus_json_serializer.py` | `buf lint`, `libs/proto/gen/go/...` |
| **Frames & Audio Pool** (`frames/frames.py`) | `libs/frames` | Done | `test_frames_interruptible.py`, `test_frames_input_output.py` | `libs/frames/frame_test.go`, `libs/frames/parity_test.go` |
| **Pipeline, Output Transport, Filters & Service Switcher** (`pipeline/`, `processors/`, `transports/base_output.py`) | `libs/pipeline` | Done | `test_frame_processor.py`, `test_frame_queue.py`, `test_parallel_pipeline.py`, `test_filters.py`, `test_service_switcher.py`, `test_idle_frame_processor.py`, `test_base_output_transport.py` | `libs/pipeline/pipeline_test.go`, `libs/pipeline/parity_test.go`, `libs/pipeline/extras_test.go`, `libs/pipeline/output_transport_test.go` |
| **Pipeline Observers** (`observers/`) | `libs/pipeline` | Done | `test_turn_tracking_observer.py`, `test_user_bot_latency_observer.py`, `test_error_observer.py`, `test_function_call_observer.py`, `test_speaking_observer.py`, `test_startup_timing_observer.py`, `test_service_metrics_observer.py` | `libs/pipeline/extras_test.go` |
| **Worker Bus (Local, NATS, Valkey & Protobuf Wire)** (`bus/`) | `libs/bus`, `libs/bus/nats`, `libs/bus/valkey` | Done | `test_bus.py`, `test_bridge_processor.py`, `test_bus_network.py` | `libs/bus/bus_test.go`, `libs/bus/codec_test.go`, `libs/bus/nats/nats_test.go`, `libs/bus/valkey/valkey_test.go` |
| **Workers, Registry & Job RPC** (`workers/`, `registry/`) | `libs/worker` | Done | `test_base_worker.py`, `test_runner.py`, `test_worker_observer.py` | `libs/worker/worker_test.go` |
| **Audio Utilities, Recording, Mixing & DTMF** (`audio/`) | `libs/audio` | Done | `test_g711.py`, `test_dtmf_utils.py`, `test_dtmf_aggregator.py`, `test_audio_utils.py`, `test_vad_controller.py`, `test_audio_buffer_processor.py`, `test_speech_segment_buffer.py`, `test_soundfile_mixer.py` | `libs/audio/audio_test.go`, `libs/audio/parity_test.go`, `libs/audio/recording_test.go` |
| **Rust WASM DSP & Silero VAD v5** (`audio/resamplers`, `rnnoise`, `silero.py`) | `libs/dsp` + `libs/dsp/go` | Done | `test_silero_vad.py`, `test_sinc_resampler.py`, `test_filters.py` | `libs/dsp/tests/dsp_test.rs`, `libs/dsp/go/dsp_test.go` |
| **SmartTurn v3.2 Analyzer (ONNX `ort` + `purego` + WASM)** (`audio/turn/smart_turn/`) | `libs/smartturn` + `libs/smartturn/go` | Done | `test_base_smart_turn_buffer.py` (Whisper Slaney Log-Mel + 8s left-pad + `smart-turn-v3.2-cpu.onnx` embedded & external) | `libs/smartturn/tests/smartturn_test.rs`, `libs/smartturn/go/smartturn_test.go` |
| **User Turn Strategies, Mute, Idle & Speculation** (`turns/`) | `libs/turns` | Done | `test_user_turn_controller.py`, `test_user_turn_start_strategy.py`, `test_user_turn_stop_strategy.py`, `test_wake_phrase_user_turn_start_strategy.py`, `test_user_mute_strategy.py`, `test_user_idle_controller.py`, `test_speculation_gate.py` | `libs/turns/controller_test.go`, `libs/turns/strategies_test.go` |
| **LLM Context, Tools, Aggregators, BaseTTS & Word Timestamps** (`processors/aggregators/`, `services/tts_service.py`) | `libs/llm` | Done | `test_context_aggregators_universal.py`, `test_aggregators.py`, `test_function_calling_adapters.py`, `test_context_summarization.py`, `test_tts_service.py` | `libs/llm/llm_test.go`, `libs/llm/parity_test.go`, `libs/llm/tts_base_test.go` |
| **Conversation Flows Engine** (`flows/`) | `libs/flows` | Done | `test_flows_flow.py`, `test_flows_manager.py`, `test_flows_actions.py`, `test_flows_context_strategies.py` | `libs/flows/flows_test.go` |
| **Streaming Text & Expressive Parser** (`utils/text/`, `expressive/`) | `libs/text` + `libs/text/go` | Done | `test_english_sentence_aggregation.py`, `test_tagged_llm_text_parser.py`, `test_skip_tags_aggregator.py`, `test_word_count.py` | `libs/text/tests/text_test.rs`, `libs/text/go/text_test.go` |
| **RTVI Protocol** (`processors/frameworks/rtvi/`) | `libs/rtvi` | Done | `test_rtvi_processor.py`, `test_rtvi_observer_pushes.py`, `test_rtvi_observer_speaker.py`, `test_rtvi_observer_metrics.py`, `test_rtvi_conformance.py` | `libs/rtvi/rtvi_test.go`, `libs/rtvi/parity_test.go` |
| **OpenTelemetry Latency Observer** (`utils/tracing/`) | `libs/otel` | Done | `test_ttfb_metrics.py`, `test_tracing_context.py` | `libs/otel/observer_test.go` |
| **WebSocket & Telephony Serializers** (`transports/websocket/`, `serializers/`) | `libs/transports/websocket` | Done | `test_websocket_transport.py`, `test_twilio_serializer.py`, `test_telnyx_serializer.py`, `test_plivo_serializer.py` | `libs/transports/websocket/websocket_test.go` |
| **WebRTC (Pion v4)** (`transports/smallwebrtc/`) | `libs/transports/webrtc` | Done | `test_smallwebrtc_transport.py`, `test_smallwebrtc_request_handler.py` | `libs/transports/webrtc/webrtc_test.go` |
| **LiveKit Transport** (`transports/livekit/`) | `libs/transports/livekit` | Done | `test_livekit_transport.py` | `libs/transports/livekit/livekit_test.go` |
| **SIP / RTP Transport** (`transports/sip/`) | `libs/transports/sip` | Done | `test_sip_transport.py`, `test_sip_connection.py` | `libs/transports/sip/sip_test.go` |
| **Golden AI Providers** (`services/{openai,anthropic,google,deepgram,cartesia,elevenlabs}/`) | `libs/providers/*` | Done | `test_openai_llm.py`, `test_openai_realtime.py`, `test_openai_tts.py`, `test_anthropic_llm_context_conversion.py`, `test_google_llm.py`, `test_gemini_live.py`, `test_deepgram_stt.py`, `test_deepgram_tts.py`, `test_cartesia_tts.py`, `test_elevenlabs_tts.py`, `test_websocket_stt_reconnect.py`, `test_websocket_tts_keepalive.py` | `libs/providers/*/*_test.go` |
| **Behavioral Evals (YAML + LLM Judge + Remote WS + JSONL)** (`evals/`) | `libs/eval` | Done | `test_evals_scenario.py`, `test_evals_judge.py`, `test_evals_session.py` | `libs/eval/eval_test.go` |
| **CLI, Config Runner & Deploy** (`cli/`, `runner/`) | `apps/pipego`, `deploy/`, `.github/` | Done | `test_runner_run.py` | `apps/pipego/main_test.go` |

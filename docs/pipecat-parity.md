# Pipecat → Pipego Feature & Test Parity

> English | [简体中文](pipecat-parity.zh-CN.md)

> Related: [Architecture Blueprint](architecture.md) · [LiveKit & LiveKit Agents Inspirations](livekit-inspirations.md) · [AGENTS.md](../AGENTS.md)

This matrix tracks complete subsystem and unit-test parity between upstream [Pipecat](https://github.com/pipecat-ai/pipecat) and **Pipego**.

| Upstream Reference | Repository | Release / Tag | Commit |
| :--- | :--- | :--- | :--- |
| **Pipecat** | `https://github.com/pipecat-ai/pipecat` | `v1.19.0` (2026-12-17) | `a354ccace26507d6b9d7f6602e6c38562ae79703` |

Status legend:
* `Done`: Full subsystem semantics implemented and upstream unit tests ported.
* `Partial`: Core implemented; additional subsystem components or upstream tests remaining.
* `Planned`: Scheduled for implementation.

| Subsystem | Pipego Module | Status | Upstream Reference Tests | Pipego Tests |
| :--- | :--- | :--- | :--- | :--- |
| **Protobuf Contracts** (`frames/frames.proto`, bus/control RPC) | `proto` | Done | `test_bus_json_serializer.py` | `buf lint`, `proto/gen/go/...` |
| **Frames, Multimodal, Perception & Audio Pool** (`frames/frames.py`) | `frames` | Done | `test_frames_interruptible.py`, `test_frames_input_output.py` | `frames/frame_test.go`, `frames/parity_test.go` |
| **Pipeline, Clocks, Producer/Consumer, VideoInSampler, Delegation, Voicemail Gate & Security** (`pipeline/`, `processors/`, `transports/base_{input,output}.py`, `utils/time.py`) | `pipeline` | Done | `test_frame_processor.py`, `test_frame_queue.py`, `test_parallel_pipeline.py`, `test_sync_parallel_pipeline.py`, `test_filters.py`, `test_service_switcher.py`, `test_idle_frame_processor.py`, `test_base_input_transport.py`, `test_base_output_transport.py`, `test_gated_llm_context.py`, `test_voicemail_detector.py`, `test_aggregated_frame_sequencer.py`, `test_consumer_producer.py` | `pipeline/pipeline_test.go`, `pipeline/parity_test.go`, `pipeline/extras_test.go`, `pipeline/output_transport_test.go`, `pipeline/batch_a_test.go`, `pipeline/phase3_test.go` |
| **Pipeline & Structured Log Observers** (`observers/`) | `pipeline` | Done | `test_turn_tracking_observer.py`, `test_user_bot_latency_observer.py`, `test_error_observer.py`, `test_function_call_observer.py`, `test_speaking_observer.py`, `test_startup_timing_observer.py`, `test_service_metrics_observer.py`, `test_llm_log_observer.py` | `pipeline/extras_test.go`, `pipeline/phase3_test.go` |
| **Worker Bus (Local, NATS, Valkey, PostgreSQL PGMQ, UI Channel & Protobuf Wire)** (`bus/`) | `bus`, `bus/nats`, `bus/valkey`, `bus/pgmq` | Done | `test_bus.py`, `test_bridge_processor.py`, `test_bus_network.py`, `test_pgmq_bus.py` | `bus/bus_test.go`, `bus/codec_test.go`, `bus/ui_test.go`, `bus/nats/nats_test.go`, `bus/valkey/valkey_test.go`, `bus/pgmq/pgmq_test.go` |
| **Workers, Registry & Job RPC** (`workers/`, `registry/`) | `worker` | Done | `test_base_worker.py`, `test_runner.py`, `test_worker_observer.py` | `worker/worker_test.go` |
| **Audio Codecs (Opus 48kHz `purego`, G.722 16kHz, G.711 A/μ-law), Volume/Filters, S3 SigV4 & Dual-Track Streaming Recorder** (`audio/`) | `audio` | Done | `test_g711.py`, `test_dtmf_utils.py`, `test_dtmf_aggregator.py`, `test_audio_utils.py`, `test_vad_controller.py`, `test_audio_buffer_processor.py`, `test_speech_segment_buffer.py`, `test_soundfile_mixer.py` | `audio/audio_test.go`, `audio/parity_test.go`, `audio/recording_test.go`, `audio/wideband_test.go` |
| **Rust WASM DSP & Multi-Rate Silero VAD v5 (8kHz + 16kHz + Auto-Resample)** (`audio/resamplers`, `rnnoise`, `silero.py`) | `dsp` + `dsp/rust` | Done | `test_silero_vad.py`, `test_sinc_resampler.py`, `test_filters.py` | `dsp/rust/tests/dsp_test.rs`, `dsp/dsp_test.go` |
| **SmartTurn v3.2 Analyzer (Pure-Go QDQ ONNX + `ort`/`purego` + HTTP + WASM)** (`audio/turn/smart_turn/`) | `smartturn` + `smartturn/rust` | Done | `test_base_smart_turn_buffer.py`, `test_http_smart_turn.py` | `smartturn/rust/tests/smartturn_test.rs`, `smartturn/smartturn_test.go` |
| **Turn Classifiers (LLM, Tone, Voice, OpenAI/Google/Clef/Hume/Nemotron/Zoom/JEV Decisions)** (`classifiers/`) | `classifiers` | Done | `test_classifiers.py`, `test_tone_classifier.py`, `test_voice_classifier.py` | `classifiers/classifiers_test.go` |
| **Expressive Voice System (PerceptionStore, Readers, Policy & ToneTagger)** (`expressive/`) | `expressive` | Done | `test_expressive_policy.py`, `test_tone_tagger.py`, `test_perception_readers.py` | `expressive/expressive_test.go` |
| **User Turn Start/Stop/Mute Strategies (incl. CJK MinWords, Quiet VAD & Paired External PTT), Eager Speculation, LLM/Classifier Stop & Empty Turn Filter** (`turns/`) | `turns` | Done | `test_user_turn_controller.py`, `test_user_turn_start_strategy.py`, `test_user_turn_stop_strategy.py`, `test_wake_phrase_user_turn_start_strategy.py`, `test_user_mute_strategy.py`, `test_user_idle_controller.py`, `test_speculation_gate.py`, `test_empty_user_turn.py` | `turns/controller_test.go`, `turns/strategies_test.go`, `turns/advanced_test.go` |
| **LLM Context, Word-Aligned Interruption Truncation, Vision/ImageGen, Streamable HTTP + Stdio MCP, Goal IVR & FIFO BaseTTS** (`processors/aggregators/`, `services/mcp_service.py`, `services/tts_service.py`, `extensions/ivr/`) | `llm` | Done | `test_context_aggregators_universal.py`, `test_aggregators.py`, `test_function_calling_adapters.py`, `test_context_summarization.py`, `test_tts_service.py`, `test_llm_reasoning_token_usage.py`, `test_function_call_cancel_pipeline.py`, `test_expression_formatter.py`, `test_mcp_service.py`, `test_wait_reassurance_llm_extension.py`, `test_ivr_navigation.py` | `llm/llm_test.go`, `llm/parity_test.go`, `llm/tts_base_test.go`, `llm/batch_a_test.go`, `llm/phase2_test.go` |
| **Conversation Flows Engine (Node/Global Tools, PostActions & Dynamic Transitions)** (`flows/`) | `flows` | Done | `test_flows_flow.py`, `test_flows_manager.py`, `test_flows_actions.py`, `test_flows_context_strategies.py` | `flows/flows_test.go` |
| **Streaming Text & 13 Spoken TTS Text Transforms** (`utils/text/`) | `text` + `text/rust` | Done | `test_english_sentence_aggregation.py`, `test_tagged_llm_text_parser.py`, `test_skip_tags_aggregator.py`, `test_word_count.py`, `test_text_transforms.py` | `text/rust/tests/text_test.rs`, `text/text_test.go`, `text/transforms_test.go` |
| **RTVI v1.0 Protocol (`describe/get/update-config`, `actions`, `append-to-context`, `client-message`)** (`processors/frameworks/rtvi/`) | `rtvi` | Done | `test_rtvi_processor.py`, `test_rtvi_observer_pushes.py`, `test_rtvi_observer_speaker.py`, `test_rtvi_observer_metrics.py`, `test_rtvi_conformance.py` | `rtvi/rtvi_test.go`, `rtvi/parity_test.go` |
| **OpenTelemetry Latency Observer** (`utils/tracing/`) | `otel` | Done | `test_ttfb_metrics.py`, `test_tracing_context.py` | `otel/observer_test.go` |
| **WebSocket (Server/Client) & 8 Telephony Serializers** (`transports/websocket/`, `serializers/`) | `transports/websocket` | Done | `test_websocket_transport.py`, `test_websocket_client_transport.py`, `test_twilio_serializer.py`, `test_telnyx_serializer.py`, `test_plivo_serializer.py`, `test_vonage_serializer.py`, `test_genesys_serializer.py`, `test_exotel_serializer.py`, `test_jambonz_serializer.py`, `test_amazon_connect_serializer.py` | `transports/websocket/websocket_test.go`, `transports/websocket/telephony_extra_test.go` |
| **WebRTC 48kHz Opus/G.722/Video/DataChannel, `RequestHandler` Trickle ICE & Playground UI** (`transports/smallwebrtc/`) | `transports/webrtc` | Done | `test_smallwebrtc_transport.py`, `test_smallwebrtc_request_handler.py` | `transports/webrtc/webrtc_test.go` |
| **LiveKit Audio/Video/Wideband Transport** (`transports/livekit/`) | `transports/livekit` | Done | `test_livekit_transport.py` | `transports/livekit/livekit_test.go` |
| **SIP / RTP / SDES SRTP / Digest `REGISTER` / Outbound `INVITE` / G.722 / RFC2833 Transport** (`transports/sip/`) | `transports/sip` | Done | `test_sip_transport.py`, `test_sip_connection.py` | `transports/sip/sip_test.go`, `transports/sip/dtmf_control_test.go`, `transports/sip/srtp_test.go` |
| **Local Stream & Live Zero-CGO Microphone/Speaker Transport** (`transports/local/`) | `transports/local` | Done | `test_base_input_transport.py`, `test_base_output_transport.py` | `transports/local/local_test.go` |
| **Daily (`libdaily_core` via `purego`), MoQ-Lite/Hang (`moq-net` + `hang` via `purego`), WhatsApp Business Calling & Real-Time Avatars (Tavus, HeyGen, LemonSlice)** (`transports/daily/`, `transports/moq/`, `transports/whatsapp/`, `services/tavus/`, `services/heygen/`, `services/lemonslice/`) | `transports/daily`, `transports/moq`, `transports/whatsapp`, `transports/avatar` | Done | `test_daily_transport.py`, `test_whatsapp_webhook.py`, `test_avatar_services.py` | `transports/daily/native_test.go`, `transports/daily/transport_test.go`, `transports/moq/native_test.go`, `transports/moq/transport_test.go`, `transports/whatsapp/whatsapp_test.go`, `transports/avatar/avatar_test.go` |
| **AI Providers (OpenAI Chat/Responses/Whisper/ImageGen/Realtime, Anthropic, Google Gemini/Live + Cloud STT v2 gRPC & Cloud TTS Chirp 3 HD, AWS Bedrock/Polly/Transcribe, Deepgram STT+Keyterms/Aura TTS, Cartesia Ink STT/Sonic TTS, ElevenLabs Realtime STT/TTS, Azure TTS/STT/Voice Live S2S, AssemblyAI U3 Pro, Gladia/Soniox Realtime STT+TTS/Speechmatics Realtime STT, Fish/MiniMax/Rime, OpenAI-Compat x15)** (`services/`) | `providers/*` | Done | `test_openai_llm.py`, `test_openai_realtime.py`, `test_openai_tts.py`, `test_anthropic_llm_context_conversion.py`, `test_google_llm.py`, `test_gemini_live.py`, `test_google_stt.py`, `test_google_tts.py`, `test_aws_bedrock.py`, `test_deepgram_stt.py`, `test_cartesia_stt.py`, `test_cartesia_tts.py`, `test_elevenlabs_stt.py`, `test_elevenlabs_tts.py`, `test_soniox_stt.py`, `test_soniox_tts.py`, `test_speechmatics_stt.py`, `test_ollama_llm.py`, `test_assemblyai_stt.py`, `test_azure_tts.py` | `providers/*/*_test.go`, `providers/openai/responses_test.go`, `providers/azure/voice_live_test.go`, `providers/google/cloud_speech_test.go`, `providers/speechextra/realtime_test.go` |
| **Behavioral Evals, Autonomous Persona Simulation, Audio Evals & Event Matchers** (`evals/`) | `eval` | Done | `test_evals_scenario.py`, `test_evals_judge.py`, `test_evals_session.py`, `test_evals_suite.py`, `test_evals_conversation.py` | `eval/eval_test.go`, `eval/simulation_test.go` |
| **CLI (`init [quickstart]`, `run`, `serve`, `eval {run,suite,judge,smoke}`, `list`, `doctor`, `version`), Layered TOML/YAML/`PIPEGO_*` Config, Examples & CI** (`cli/`, `runner/`, `examples/`) | `cmd/pipego`, `examples/*`, `deploy/`, `.github/` | Done | `test_runner_run.py` | `cmd/pipego/main_test.go`, `cmd/pipego/config_test.go`, `examples/*/*_test.go` |

---

## Runnable Examples Catalog (`examples/*`)

Rather than duplicating provider permutations, Pipego ships **19 standalone Go module examples** covering every distinct Pipecat / `pipecat-examples` backend domain plus LiveKit-inspired production reliability patterns, all runnable and verifiable offline via `go test -race ./...`:

| Pipego Example | Pipecat / LiveKit Domain | Capabilities Demonstrated |
| :--- | :--- | :--- |
| `examples/voice-bot` | `getting-started/`, `voice/` | Core end-to-end real-time voice pipeline |
| `examples/function-calling` | `function-calling/` | Tool schema registration, invocation & wait reassurance |
| `examples/mcp-tools` | `mcp/` | Streamable HTTP MCP JSON-RPC 2.0 discovery & tool invocation |
| `examples/realtime-voice` | `realtime/` | OpenAI Realtime speech-to-speech WebSocket streaming & tools |
| `examples/turn-management` | `turn-management/` | Silero VAD, SmartTurn v3.2, `FalseInterruptionGuard`, dynamic EMA endpointing, `UserTurnLimit`, bounded `SpeculationGate` |
| `examples/context-memory` | `context-summarization/`, `persistent-context/` | Rolling context summarization & JSON disk persistence |
| `examples/flows-bot` | `flows/` | State-machine conversation flows & node transitions |
| `examples/expressive-tts` | `expressive-conversation/` | Cross-provider expressive speech markup adaptation |
| `examples/vision-multimodal` | `vision/` | Multimodal image + text frame processing |
| `examples/telephony-twilio` | `transports/` (telephony) | Twilio Media Streams & μ-law frame serialization |
| `examples/transports-showcase` | `transports/` | SmallWebRTC (`/api/offer`, `/webrtc-ui`, playout-delay), WebSocket/RTVI (`/ws`), SIP G.722 |
| `examples/observability-audio` | `observability/`, `audio/` | OpenTelemetry observer, stereo WAV recording, equal-power background mixer, `SessionReport` |
| `examples/multi-worker` | `multi-worker/` | Local cooperating workers & streaming Job RPC |
| `examples/distributed-workers` | `multi-worker/` (`parallel-debate`, `distributed-handoff`) | `CallJobGroup` fan-out, monotonic `AttemptFence`, HMAC `JobTokenIssuer`, least-loaded selection, bounded Protobuf bus |
| `examples/resilient-agent` | LiveKit & LiveKit Agents production stack | `FallbackProcessor`, `GuardrailProcessor`, `SentenceStreamPacer`, `FillerScheduler`, `BackgroundAudioPlayer`, PII-redacted `SessionReport` |
| `examples/ivr-navigation` | `pipecat-examples/ivr-navigation` | Automated phone-tree traversal (`llm.IVRNavigator`), `audio.DTMFAggregator`, adaptive VAD `stop_secs`, SIP G.722 |
| `examples/s3-recording` | `pipecat-examples/audio-recording-s3-multipart-upload` | Disk-backed stereo `DiskStreamRecorder` + zero-SDK AWS SigV4 `S3Storage` WAV upload |
| `examples/moq-agent` | `pipecat-examples/moq/agent-server` | Announcement-driven multi-session Media over QUIC (`moq.Transport`) voice agent server |
| `examples/rtvi-client-control` | `pipecat-examples/{client-function-calling,push-to-talk}` | RTVI bidirectional client tool callbacks + Push-to-Talk (`PTTGateProcessor`) over WebSocket |

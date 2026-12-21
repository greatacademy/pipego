# Pipecat → PipeGo 功能与测试对照表

> [English](parity.md) | 简体中文

> 相关文档：[架构蓝图](architecture.zh-CN.md) · [AGENTS.zh-CN.md](../AGENTS.zh-CN.md)

本表跟踪上游 [Pipecat](https://github.com/pipecat-ai/pipecat) 与 **PipeGo** 之间全量核心子系统及单元测试的对齐进度。

状态说明：
* `已完成`：子系统完整语义已实现，上游核心单元测试已移植通过。
* `进行中`：核心已落地，仍有子组件或上游测试待补齐。
* `计划中`：待实现。

| 子系统 | PipeGo 模块 | 状态 | 上游参考测试 | PipeGo 测试 |
| :--- | :--- | :--- | :--- | :--- |
| **Protobuf 契约**（`frames/frames.proto`、总线/控制面 RPC） | `libs/proto` | 已完成 | `test_bus_json_serializer.py` | `buf lint`、`libs/proto/gen/go/...` |
| **帧体系与音频对象池**（`frames/frames.py`） | `libs/frames` | 已完成 | `test_frames_interruptible.py`、`test_frames_input_output.py` | `libs/frames/frame_test.go`、`libs/frames/parity_test.go` |
| **管道、输入/输出传输、过滤器、语音信箱检测与服务热切换**（`pipeline/`、`processors/`、`transports/base_{input,output}.py`） | `libs/pipeline` | 已完成 | `test_frame_processor.py`、`test_frame_queue.py`、`test_parallel_pipeline.py`、`test_sync_parallel_pipeline.py`、`test_filters.py`、`test_service_switcher.py`、`test_idle_frame_processor.py`、`test_base_input_transport.py`、`test_base_output_transport.py`、`test_gated_llm_context.py`、`test_voicemail_detector.py`、`test_aggregated_frame_sequencer.py` | `libs/pipeline/pipeline_test.go`、`libs/pipeline/parity_test.go`、`libs/pipeline/extras_test.go`、`libs/pipeline/output_transport_test.go`、`libs/pipeline/batch_a_test.go` |
| **管道观测器套件**（`observers/`） | `libs/pipeline` | 已完成 | `test_turn_tracking_observer.py`、`test_user_bot_latency_observer.py`、`test_error_observer.py`、`test_function_call_observer.py`、`test_speaking_observer.py`、`test_startup_timing_observer.py`、`test_service_metrics_observer.py` | `libs/pipeline/extras_test.go` |
| **Worker 总线（进程内、NATS、Valkey 与 Protobuf 编码）**（`bus/`） | `libs/bus`、`libs/bus/nats`、`libs/bus/valkey` | 已完成 | `test_bus.py`、`test_bridge_processor.py`、`test_bus_network.py` | `libs/bus/bus_test.go`、`libs/bus/codec_test.go`、`libs/bus/nats/nats_test.go`、`libs/bus/valkey/valkey_test.go` |
| **Worker、注册表与 Job RPC**（`workers/`、`registry/`） | `libs/worker` | 已完成 | `test_base_worker.py`、`test_runner.py`、`test_worker_observer.py` | `libs/worker/worker_test.go` |
| **音频工具、双路录音、混音与 DTMF 聚合**（`audio/`） | `libs/audio` | 已完成 | `test_g711.py`、`test_dtmf_utils.py`、`test_dtmf_aggregator.py`、`test_audio_utils.py`、`test_vad_controller.py`、`test_audio_buffer_processor.py`、`test_speech_segment_buffer.py`、`test_soundfile_mixer.py` | `libs/audio/audio_test.go`、`libs/audio/parity_test.go`、`libs/audio/recording_test.go` |
| **Rust WASM DSP 与 Silero VAD v5**（`audio/resamplers`、`rnnoise`、`silero.py`） | `libs/dsp` + `libs/dsp/go` | 已完成 | `test_silero_vad.py`、`test_sinc_resampler.py`、`test_filters.py` | `libs/dsp/tests/dsp_test.rs`、`libs/dsp/go/dsp_test.go` |
| **SmartTurn v3.2 分析器（ONNX `ort` + `purego` + WASM）**（`audio/turn/smart_turn/`） | `libs/smartturn` + `libs/smartturn/go` | 已完成 | `test_base_smart_turn_buffer.py`（Whisper Slaney Log-Mel + 8s 左补零 + `smart-turn-v3.2-cpu.onnx` 内嵌与外部加载） | `libs/smartturn/tests/smartturn_test.rs`、`libs/smartturn/go/smartturn_test.go` |
| **用户轮次策略、静音、空闲与推测执行**（`turns/`） | `libs/turns` | 已完成 | `test_user_turn_controller.py`、`test_user_turn_start_strategy.py`、`test_user_turn_stop_strategy.py`、`test_wake_phrase_user_turn_start_strategy.py`、`test_user_mute_strategy.py`、`test_user_idle_controller.py`、`test_speculation_gate.py` | `libs/turns/controller_test.go`、`libs/turns/strategies_test.go` |
| **LLM 上下文（多模态、Token 统计、工具取消）、MCP、表达适配、IVR、BaseTTS 与词级时间戳**（`processors/aggregators/`、`services/mcp_service.py`） | `libs/llm` | 已完成 | `test_context_aggregators_universal.py`、`test_aggregators.py`、`test_function_calling_adapters.py`、`test_context_summarization.py`、`test_tts_service.py`、`test_llm_reasoning_token_usage.py`、`test_function_call_cancel_pipeline.py`、`test_expression_formatter.py`、`test_mcp_service.py`、`test_wait_reassurance_llm_extension.py`、`test_ivr_navigation.py` | `libs/llm/llm_test.go`、`libs/llm/parity_test.go`、`libs/llm/tts_base_test.go`、`libs/llm/batch_a_test.go` |
| **多阶段对话流引擎（Flows）**（`flows/`） | `libs/flows` | 已完成 | `test_flows_flow.py`、`test_flows_manager.py`、`test_flows_actions.py`、`test_flows_context_strategies.py` | `libs/flows/flows_test.go` |
| **流式文本与表达标签解析**（`utils/text/`、`expressive/`） | `libs/text` + `libs/text/go` | 已完成 | `test_english_sentence_aggregation.py`、`test_tagged_llm_text_parser.py`、`test_skip_tags_aggregator.py`、`test_word_count.py` | `libs/text/tests/text_test.rs`、`libs/text/go/text_test.go` |
| **RTVI 协议**（`processors/frameworks/rtvi/`） | `libs/rtvi` | 已完成 | `test_rtvi_processor.py`、`test_rtvi_observer_pushes.py`、`test_rtvi_observer_speaker.py`、`test_rtvi_observer_metrics.py`、`test_rtvi_conformance.py` | `libs/rtvi/rtvi_test.go`、`libs/rtvi/parity_test.go` |
| **OpenTelemetry 延迟观测**（`utils/tracing/`） | `libs/otel` | 已完成 | `test_ttfb_metrics.py`、`test_tracing_context.py` | `libs/otel/observer_test.go` |
| **WebSocket（服务端/客户端）与 8 家电话序列化器**（`transports/websocket/`、`serializers/`） | `libs/transports/websocket` | 已完成 | `test_websocket_transport.py`、`test_websocket_client_transport.py`、`test_twilio_serializer.py`、`test_telnyx_serializer.py`、`test_plivo_serializer.py`、`test_vonage_serializer.py`、`test_genesys_serializer.py`、`test_exotel_serializer.py`、`test_jambonz_serializer.py`、`test_amazon_connect_serializer.py` | `libs/transports/websocket/websocket_test.go`、`libs/transports/websocket/telephony_extra_test.go` |
| **WebRTC 音视频与 DataChannel（Pion v4）**（`transports/smallwebrtc/`） | `libs/transports/webrtc` | 已完成 | `test_smallwebrtc_transport.py`、`test_smallwebrtc_request_handler.py` | `libs/transports/webrtc/webrtc_test.go` |
| **LiveKit 传输层**（`transports/livekit/`） | `libs/transports/livekit` | 已完成 | `test_livekit_transport.py` | `libs/transports/livekit/livekit_test.go` |
| **SIP / RTP / RFC2833 / HOLD / REFER 传输层**（`transports/sip/`） | `libs/transports/sip` | 已完成 | `test_sip_transport.py`、`test_sip_connection.py` | `libs/transports/sip/sip_test.go`、`libs/transports/sip/dtmf_control_test.go` |
| **本地流式音频传输层（零 CGO）**（`transports/local/`） | `libs/transports/local` | 已完成 | `test_base_input_transport.py`、`test_base_output_transport.py` | `libs/transports/local/local_test.go` |
| **AI 服务商（OpenAI、Anthropic、Google、Deepgram、Cartesia、ElevenLabs、OpenAI 兼容 10 家预设、AssemblyAI、Azure）**（`services/`） | `libs/providers/*` | 已完成 | `test_openai_llm.py`、`test_openai_realtime.py`、`test_openai_tts.py`、`test_anthropic_llm_context_conversion.py`、`test_google_llm.py`、`test_gemini_live.py`、`test_deepgram_stt.py`、`test_deepgram_tts.py`、`test_cartesia_tts.py`、`test_elevenlabs_tts.py`、`test_websocket_stt_reconnect.py`、`test_websocket_tts_keepalive.py`、`test_ollama_llm.py`、`test_assemblyai_stt.py`、`test_azure_tts.py` | `libs/providers/*/*_test.go` |
| **行为评测框架（YAML + LLM 裁判 + 远程 WS + 并发套件 + 录制器）**（`evals/`） | `libs/eval` | 已完成 | `test_evals_scenario.py`、`test_evals_judge.py`、`test_evals_session.py`、`test_evals_suite.py`、`test_evals_conversation.py` | `libs/eval/eval_test.go` |
| **CLI、SmartTurn 运行器、示例套件与部署**（`cli/`、`runner/`、`examples/`） | `apps/pipego`、`examples/*`、`deploy/`、`.github/` | 已完成 | `test_runner_run.py` | `apps/pipego/main_test.go`、`examples/*/*_test.go` |

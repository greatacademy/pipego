# Pipecat → Pipego 功能与测试对照表

> [English](pipecat-parity.md) | 简体中文

> 相关文档：[架构蓝图](architecture.zh-CN.md) · [LiveKit 与 LiveKit Agents 借鉴设计](livekit-inspirations.zh-CN.md) · [AGENTS.zh-CN.md](../AGENTS.zh-CN.md)

本表跟踪上游 [Pipecat](https://github.com/pipecat-ai/pipecat) 与 **Pipego** 之间全量核心子系统及单元测试的对齐进度。

| 上游参考项目 | 仓库地址 | 参考版本 / Tag | Commit |
| :--- | :--- | :--- | :--- |
| **Pipecat** | `https://github.com/pipecat-ai/pipecat` | `v1.19.0`（2026-12-17） | `a354ccace26507d6b9d7f6602e6c38562ae79703` |

状态说明：
* `已完成`：子系统完整语义已实现，上游核心单元测试已移植通过。
* `进行中`：核心已落地，仍有子组件或上游测试待补齐。
* `计划中`：待实现。

| 子系统 | Pipego 模块 | 状态 | 上游参考测试 | Pipego 测试 |
| :--- | :--- | :--- | :--- | :--- |
| **Protobuf 契约**（`frames/frames.proto`、总线/控制面 RPC） | `proto` | 已完成 | `test_bus_json_serializer.py` | `buf lint`、`proto/gen/go/...` |
| **帧体系、多模态、感知帧与音频对象池**（`frames/frames.py`） | `frames` | 已完成 | `test_frames_interruptible.py`、`test_frames_input_output.py` | `frames/frame_test.go`、`frames/parity_test.go` |
| **管道、时钟、Producer/Consumer、视频抽帧器、预测委托、门控语音信箱与安全防护**（`pipeline/`、`processors/`、`transports/base_{input,output}.py`、`utils/time.py`） | `pipeline` | 已完成 | `test_frame_processor.py`、`test_frame_queue.py`、`test_parallel_pipeline.py`、`test_sync_parallel_pipeline.py`、`test_filters.py`、`test_service_switcher.py`、`test_idle_frame_processor.py`、`test_base_input_transport.py`、`test_base_output_transport.py`、`test_gated_llm_context.py`、`test_voicemail_detector.py`、`test_aggregated_frame_sequencer.py`、`test_consumer_producer.py` | `pipeline/pipeline_test.go`、`pipeline/parity_test.go`、`pipeline/extras_test.go`、`pipeline/output_transport_test.go`、`pipeline/batch_a_test.go`、`pipeline/phase3_test.go` |
| **管道观测器与结构化日志观测器套件**（`observers/`） | `pipeline` | 已完成 | `test_turn_tracking_observer.py`、`test_user_bot_latency_observer.py`、`test_error_observer.py`、`test_function_call_observer.py`、`test_speaking_observer.py`、`test_startup_timing_observer.py`、`test_service_metrics_observer.py`、`test_llm_log_observer.py` | `pipeline/extras_test.go`、`pipeline/phase3_test.go` |
| **Worker 总线（进程内、NATS、Valkey、PostgreSQL PGMQ、UI 消息通道与 Protobuf 编码）**（`bus/`） | `bus`、`bus/nats`、`bus/valkey`、`bus/pgmq` | 已完成 | `test_bus.py`、`test_bridge_processor.py`、`test_bus_network.py`、`test_pgmq_bus.py` | `bus/bus_test.go`、`bus/codec_test.go`、`bus/ui_test.go`、`bus/nats/nats_test.go`、`bus/valkey/valkey_test.go`、`bus/pgmq/pgmq_test.go` |
| **Worker、注册表与 Job RPC**（`workers/`、`registry/`） | `worker` | 已完成 | `test_base_worker.py`、`test_runner.py`、`test_worker_observer.py` | `worker/worker_test.go` |
| **宽带编解码器（Opus 48kHz `purego`、G.722 16kHz、G.711 A/μ-law）、音量与滤波链、S3 SigV4 与双轨流式录音**（`audio/`） | `audio` | 已完成 | `test_g711.py`、`test_dtmf_utils.py`、`test_dtmf_aggregator.py`、`test_audio_utils.py`、`test_vad_controller.py`、`test_audio_buffer_processor.py`、`test_speech_segment_buffer.py`、`test_soundfile_mixer.py` | `audio/audio_test.go`、`audio/parity_test.go`、`audio/recording_test.go`、`audio/wideband_test.go` |
| **Rust WASM DSP 与多采样率 Silero VAD v5（8kHz + 16kHz + 自动重采样）**（`audio/resamplers`、`rnnoise`、`silero.py`） | `dsp` + `dsp/rust` | 已完成 | `test_silero_vad.py`、`test_sinc_resampler.py`、`test_filters.py` | `dsp/rust/tests/dsp_test.rs`、`dsp/dsp_test.go` |
| **SmartTurn v3.2 分析器（纯 Go QDQ ONNX + `ort`/`purego` + HTTP + WASM）**（`audio/turn/smart_turn/`） | `smartturn` + `smartturn/rust` | 已完成 | `test_base_smart_turn_buffer.py`、`test_http_smart_turn.py` | `smartturn/rust/tests/smartturn_test.rs`、`smartturn/smartturn_test.go` |
| **轮次与情感分类器（LLM、Tone、Voice 与 OpenAI/Google/Clef/Hume/Nemotron/Zoom/JEV 决策分类器）**（`classifiers/`） | `classifiers` | 已完成 | `test_classifiers.py`、`test_tone_classifier.py`、`test_voice_classifier.py` | `classifiers/classifiers_test.go` |
| **表现力语音系统（PerceptionStore、感知读取器、冷却策略与 ToneTagger）**（`expressive/`） | `expressive` | 已完成 | `test_expressive_policy.py`、`test_tone_tagger.py`、`test_perception_readers.py` | `expressive/expressive_test.go` |
| **用户轮次全套启停/静音策略（含 CJK 词数统计、静默 VAD 与成对外部 PTT）、Eager 推测执行、LLM/分类器判停与空轮次过滤**（`turns/`） | `turns` | 已完成 | `test_user_turn_controller.py`、`test_user_turn_start_strategy.py`、`test_user_turn_stop_strategy.py`、`test_wake_phrase_user_turn_start_strategy.py`、`test_user_mute_strategy.py`、`test_user_idle_controller.py`、`test_speculation_gate.py`、`test_empty_user_turn.py` | `turns/controller_test.go`、`turns/strategies_test.go`、`turns/advanced_test.go` |
| **LLM 上下文、词级已播时长打断截断、视觉/生图、Streamable HTTP + Stdio MCP、目标驱动 IVR 与 FIFO BaseTTS**（`processors/aggregators/`、`services/mcp_service.py`、`extensions/ivr/`） | `llm` | 已完成 | `test_context_aggregators_universal.py`、`test_aggregators.py`、`test_function_calling_adapters.py`、`test_context_summarization.py`、`test_tts_service.py`、`test_llm_reasoning_token_usage.py`、`test_function_call_cancel_pipeline.py`、`test_expression_formatter.py`、`test_mcp_service.py`、`test_wait_reassurance_llm_extension.py`、`test_ivr_navigation.py` | `llm/llm_test.go`、`llm/parity_test.go`、`llm/tts_base_test.go`、`llm/batch_a_test.go`、`llm/phase2_test.go` |
| **多阶段对话流引擎（节点局部工具解绑、PostActions 与动态节点跳转）**（`flows/`） | `flows` | 已完成 | `test_flows_flow.py`、`test_flows_manager.py`、`test_flows_actions.py`、`test_flows_context_strategies.py` | `flows/flows_test.go` |
| **流式文本与 13 种 TTS 口语化文本转换**（`utils/text/`） | `text` + `text/rust` | 已完成 | `test_english_sentence_aggregation.py`、`test_tagged_llm_text_parser.py`、`test_skip_tags_aggregator.py`、`test_word_count.py`、`test_text_transforms.py` | `text/rust/tests/text_test.rs`、`text/text_test.go`、`text/transforms_test.go` |
| **RTVI v1.0 全量协议（`describe/get/update-config`、`actions`、`append-to-context`、`client-message`）**（`processors/frameworks/rtvi/`） | `rtvi` | 已完成 | `test_rtvi_processor.py`、`test_rtvi_observer_pushes.py`、`test_rtvi_observer_speaker.py`、`test_rtvi_observer_metrics.py`、`test_rtvi_conformance.py` | `rtvi/rtvi_test.go`、`rtvi/parity_test.go` |
| **OpenTelemetry 延迟观测**（`utils/tracing/`） | `otel` | 已完成 | `test_ttfb_metrics.py`、`test_tracing_context.py` | `otel/observer_test.go` |
| **WebSocket（服务端/客户端）与 8 家电话序列化器**（`transports/websocket/`、`serializers/`） | `transports/websocket` | 已完成 | `test_websocket_transport.py`、`test_websocket_client_transport.py`、`test_twilio_serializer.py`、`test_telnyx_serializer.py`、`test_plivo_serializer.py`、`test_vonage_serializer.py`、`test_genesys_serializer.py`、`test_exotel_serializer.py`、`test_jambonz_serializer.py`、`test_amazon_connect_serializer.py` | `transports/websocket/websocket_test.go`、`transports/websocket/telephony_extra_test.go` |
| **WebRTC 48kHz Opus/G.722/视频/DataChannel、`RequestHandler` Trickle ICE 与内置调试面板**（`transports/smallwebrtc/`） | `transports/webrtc` | 已完成 | `test_smallwebrtc_transport.py`、`test_smallwebrtc_request_handler.py` | `transports/webrtc/webrtc_test.go` |
| **LiveKit 音视频与宽带传输层**（`transports/livekit/`） | `transports/livekit` | 已完成 | `test_livekit_transport.py` | `transports/livekit/livekit_test.go` |
| **SIP / RTP / SDES SRTP / Digest `REGISTER` / 外呼 `INVITE` / G.722 / RFC2833 传输层**（`transports/sip/`） | `transports/sip` | 已完成 | `test_sip_transport.py`、`test_sip_connection.py` | `transports/sip/sip_test.go`、`transports/sip/dtmf_control_test.go`、`transports/sip/srtp_test.go` |
| **本地流式与零 CGO 系统麦克风/扬声器传输层**（`transports/local/`） | `transports/local` | 已完成 | `test_base_input_transport.py`、`test_base_output_transport.py` | `transports/local/local_test.go` |
| **Daily（`libdaily_core` 经 `purego`）、MoQ-Lite/Hang（`moq-net` + `hang` 经 `purego`）、WhatsApp Business Calling 与实时数字人（Tavus、HeyGen、LemonSlice）**（`transports/daily/`、`transports/moq/`、`transports/whatsapp/`、`services/tavus/`、`services/heygen/`、`services/lemonslice/`） | `transports/daily`、`transports/moq`、`transports/whatsapp`、`transports/avatar` | 已完成 | `test_daily_transport.py`、`test_whatsapp_webhook.py`、`test_avatar_services.py` | `transports/daily/native_test.go`、`transports/daily/transport_test.go`、`transports/moq/native_test.go`、`transports/moq/transport_test.go`、`transports/whatsapp/whatsapp_test.go`、`transports/avatar/avatar_test.go` |
| **AI 服务商（OpenAI Chat/Responses/Whisper/ImageGen/Realtime、Anthropic、Google Gemini/Live + Cloud STT v2 gRPC 流式与 Cloud TTS Chirp 3 HD、AWS Bedrock/Polly/Transcribe、Deepgram STT+提示词/Aura TTS、Cartesia Ink STT/Sonic TTS、ElevenLabs 实时 STT/TTS、Azure TTS/STT/Voice Live S2S、AssemblyAI U3 Pro、Gladia/Soniox 实时 STT+TTS/Speechmatics 实时 STT、Fish/MiniMax/Rime、OpenAI 兼容 15 家预设）**（`services/`） | `providers/*` | 已完成 | `test_openai_llm.py`、`test_openai_realtime.py`、`test_openai_tts.py`、`test_anthropic_llm_context_conversion.py`、`test_google_llm.py`、`test_gemini_live.py`、`test_google_stt.py`、`test_google_tts.py`、`test_aws_bedrock.py`、`test_deepgram_stt.py`、`test_cartesia_stt.py`、`test_cartesia_tts.py`、`test_elevenlabs_stt.py`、`test_elevenlabs_tts.py`、`test_soniox_stt.py`、`test_soniox_tts.py`、`test_speechmatics_stt.py`、`test_ollama_llm.py`、`test_assemblyai_stt.py`、`test_azure_tts.py` | `providers/*/*_test.go`、`providers/openai/responses_test.go`、`providers/azure/voice_live_test.go`、`providers/google/cloud_speech_test.go`、`providers/speechextra/realtime_test.go` |
| **行为评测框架、自主 Persona 多轮仿真、音频注入端到端评测与事件匹配器**（`evals/`） | `eval` | 已完成 | `test_evals_scenario.py`、`test_evals_judge.py`、`test_evals_session.py`、`test_evals_suite.py`、`test_evals_conversation.py` | `eval/eval_test.go`、`eval/simulation_test.go` |
| **CLI（`init [quickstart]`、`run`、`serve`、`eval {run,suite,judge,smoke}`、`list`、`doctor`、`version`）、TOML/YAML/`PIPEGO_*` 分层配置、示例套件与 CI**（`cli/`、`runner/`、`examples/`） | `cmd/pipego`、`examples/*`、`deploy/`、`.github/` | 已完成 | `test_runner_run.py` | `cmd/pipego/main_test.go`、`cmd/pipego/config_test.go`、`examples/*/*_test.go` |

---

## 可运行示例索引（`examples/*`）

Pipego 摒弃了厂商排列组合式的重复脚本，提供 **19 个独立 Go 模块示例**，覆盖 Pipecat 与 `pipecat-examples` 所有独立后端能力域及 LiveKit 借鉴的生产级可靠性模式，且全部支持离线 `go test -race ./...` 验证：

| Pipego 示例 | 对应 Pipecat / LiveKit 主题 | 演示核心能力 |
| :--- | :--- | :--- |
| `examples/voice-bot` | `getting-started/`、`voice/` | 实时语音管道基础骨架 |
| `examples/function-calling` | `function-calling/` | 工具注册、调用与慢工具等待安抚 |
| `examples/mcp-tools` | `mcp/` | Streamable HTTP MCP JSON-RPC 2.0 发现与工具调用 |
| `examples/realtime-voice` | `realtime/` | OpenAI Realtime 端到端语音 WebSocket 流与工具调用 |
| `examples/turn-management` | `turn-management/` | Silero VAD、SmartTurn v3.2、`FalseInterruptionGuard`、动态 EMA 端点、`UserTurnLimit`、有界 `SpeculationGate` |
| `examples/context-memory` | `context-summarization/`、`persistent-context/` | 滚动对话摘要压缩与会话状态 JSON 持久化 |
| `examples/flows-bot` | `flows/` | 状态机对话流与节点流转 |
| `examples/expressive-tts` | `expressive-conversation/` | 跨厂商表达性语音标签适配 |
| `examples/vision-multimodal` | `vision/` | 图像帧与文本混合多模态推理 |
| `examples/telephony-twilio` | `transports/`（电话） | Twilio Media Streams 接入与 μ-law 序列化 |
| `examples/transports-showcase` | `transports/` | SmallWebRTC（`/api/offer`、`/webrtc-ui`、playout-delay）、WebSocket/RTVI（`/ws`）、SIP G.722 |
| `examples/observability-audio` | `observability/`、`audio/` | OpenTelemetry 观测器、双声道 WAV 录制、等功率背景混音、`SessionReport` |
| `examples/multi-worker` | `multi-worker/` | 进程内多 Worker 协同与流式 Job RPC |
| `examples/distributed-workers` | `multi-worker/`（`parallel-debate`、`distributed-handoff`） | `CallJobGroup` 并行辩论、单调 `AttemptFence`、HMAC `JobTokenIssuer`、最空闲节点选择、有界 Protobuf 总线 |
| `examples/resilient-agent` | LiveKit 借鉴生产级组合实战 | `FallbackProcessor`、`GuardrailProcessor`、`SentenceStreamPacer`、`FillerScheduler`、`BackgroundAudioPlayer`、PII 脱敏 `SessionReport` |
| `examples/ivr-navigation` | `pipecat-examples/ivr-navigation` | 自动穿越企业电话 IVR 菜单（`llm.IVRNavigator`）、`audio.DTMFAggregator`、自适应 VAD `stop_secs`、SIP G.722 |
| `examples/s3-recording` | `pipecat-examples/audio-recording-s3-multipart-upload` | 落盘流式双声道录音（`DiskStreamRecorder`）+ 零 SDK AWS SigV4 `S3Storage` 上传 |
| `examples/moq-agent` | `pipecat-examples/moq/agent-server` | 公告驱动的多会话 Media over QUIC（`moq.Transport`）语音 Agent 服务端 |
| `examples/rtvi-client-control` | `pipecat-examples/{client-function-calling,push-to-talk}` | RTVI 双向客户端工具回调 + 按键说话（`PTTGateProcessor`）WebSocket 控制流 |

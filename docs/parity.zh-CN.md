# Pipecat → PipeGo 功能与测试对照表

> [English](parity.md) | 简体中文

> 相关文档：[架构蓝图](architecture.zh-CN.md) · [AGENTS.zh-CN.md](../AGENTS.zh-CN.md)

本文件跟踪从上游 [Pipecat](https://github.com/pipecat-ai/pipecat)（`~/Code/frameworks/pipecat`）向 **PipeGo** 重写与移植的功能及测试进度。

由于 PipeGo 是全新项目：
* **不背历史兼容包袱**：Pipecat 中已废弃的旧 API（`PipelineTask`、`PipelineRunner`、`push_interruption_task_frame_and_wait`、旧 LLM Context 兼容垫片、废弃参数等）全部摒弃。
* **地道 Go + Rust 重写**：保留核心架构语义，但采用现代 Go 惯用法（`context.Context`、接口组合、Functional Options、`testing/synctest`）与精准 Rust WASM（`wazero`）。
* **测试用例移植**：尽量移植 Pipecat 中未废弃的测试用例到 Go/Rust 单元测试中（注明 `// source: tests/<file>.py` 来源）。

---

## 1. 明确摒弃的历史遗留与非目标项

| 上游模块/特性 | 摒弃原因 |
| :--- | :--- |
| `PipelineTask`、`PipelineRunner`、`pipeline_task` | Pipecat 1.3.0 已废弃，直接统一为 `PipelineWorker` 与 `WorkerRunner`。 |
| `push_interruption_task_frame_and_wait` | 已废弃，直接统一为 `BroadcastInterruption(ctx)`。 |
| `test_deprecation_markers.py`、`test_text_type_deprecations.py`、`test_adapters_llm_shims.py` | Python 历史废弃兼容层。 |
| 进程内 PyTorch / Transformers / MLX / FunASR / Kokoro / Moondream | Go 运行时非目标；通过标准 HTTP/gRPC 对接外部推理服务。 |
| `PgmqBus`（`pipecat.bus.network.pgmq`） | 面向 K8s 低延迟场景，由 NATS（主）与 Valkey（辅）替代。 |
| 黄金组合之外的小众/历史服务商 | 按需在 `libs/providers/*` 下以独立模块扩展。 |

---

## 2. 子系统与测试对照矩阵

状态说明：`已完成`（实现并通过测试）、`进行中`（核心已实现，继续补齐上游用例）、`计划中`。

| Pipecat 子系统 | PipeGo 模块 | 状态 | 上游参考测试 | PipeGo 移植测试 |
| :--- | :--- | :--- | :--- | :--- |
| **帧体系**（`frames/frames.py`） | `libs/frames` | 已完成 | `test_frames_interruptible.py`、`test_frames_input_output.py` | `libs/frames/frame_test.go`、`libs/frames/parity_test.go` |
| **管道与处理器**（`pipeline/`、`processors/`） | `libs/pipeline` | 已完成 | `test_frame_processor.py`、`test_frame_queue.py`、`test_parallel_pipeline.py`、`test_run_test.py` | `libs/pipeline/pipeline_test.go`、`libs/pipeline/parity_test.go` |
| **进程内总线**（`bus/local/`） | `libs/bus` | 已完成 | `test_bus.py`、`test_bridge_processor.py` | `libs/bus/bus_test.go` |
| **Worker、注册表与 Job RPC**（`workers/`、`registry/`） | `libs/worker` | 已完成 | `test_base_worker.py`、`test_runner.py`、`test_worker_observer.py` | `libs/worker/worker_test.go` |
| **音频工具与 VAD 控制器**（`audio/`） | `libs/audio` | 已完成 | `test_g711.py`、`test_dtmf_utils.py`、`test_audio_utils.py`、`test_vad_controller.py` | `libs/audio/audio_test.go`、`libs/audio/parity_test.go` |
| **Rust WASM DSP 与 Silero VAD**（`audio/resamplers`、`rnnoise`、`silero.py`） | `libs/dsp` + `libs/dsp/go` | 已完成 | `test_silero_vad.py`、`test_sinc_resampler.py`、`test_filters.py` | `libs/dsp/tests/dsp_test.rs`、`libs/dsp/go/dsp_test.go` |
| **用户轮次策略**（`turns/`） | `libs/turns` | 已完成 | `test_user_turn_controller.py`、`test_user_turn_start_strategy.py`、`test_user_turn_stop_strategy.py` | `libs/turns/controller_test.go` |
| **LLM 上下文、工具与聚合器**（`processors/aggregators/`） | `libs/llm` | 已完成 | `test_context_aggregators_universal.py`、`test_aggregators.py`、`test_function_calling_adapters.py` | `libs/llm/llm_test.go`、`libs/llm/parity_test.go` |
| **RTVI 协议**（`processors/frameworks/rtvi/`） | `libs/rtvi` | 已完成 | `test_rtvi_processor.py`、`test_rtvi_observer_pushes.py`、`test_rtvi_observer_speaker.py`、`test_rtvi_observer_metrics.py` | `libs/rtvi/rtvi_test.go`、`libs/rtvi/parity_test.go` |
| **WebSocket 与电话序列化器**（`transports/websocket/`、`serializers/`） | `libs/transports/websocket` | 已完成 | `test_websocket_transport.py`、`test_twilio_serializer.py`、`test_telnyx_serializer.py`、`test_plivo_serializer.py` | `libs/transports/websocket/websocket_test.go` |
| **WebRTC（Pion v4）**（`transports/smallwebrtc/`） | `libs/transports/webrtc` | 已完成 | `test_smallwebrtc_transport.py`、`test_smallwebrtc_request_handler.py` | `libs/transports/webrtc/webrtc_test.go` |
| **LiveKit 传输层**（`transports/livekit/`） | `libs/transports/livekit` | 已完成 | `test_livekit_transport.py` | `libs/transports/livekit/livekit_test.go` |
| **SIP 传输层**（`transports/sip/`） | `libs/transports/sip` | 已完成 | `test_sip_transport.py`、`test_sip_connection.py` | `libs/transports/sip/sip_test.go` |
| **OpenAI 服务商**（`services/openai/`） | `libs/providers/openai` | 已完成 | `test_openai_llm.py`、`test_openai_realtime.py`、`test_openai_tts.py` | `libs/providers/openai/openai_test.go` |
| **Anthropic 服务商**（`services/anthropic/`） | `libs/providers/anthropic` | 已完成 | `test_anthropic_llm_context_conversion.py`、`test_anthropic_stop_reason.py` | `libs/providers/anthropic/anthropic_test.go` |
| **Google Gemini 服务商**（`services/google/`） | `libs/providers/google` | 已完成 | `test_google_llm.py`、`test_gemini_live.py` | `libs/providers/google/google_test.go` |
| **Deepgram 服务商**（`services/deepgram/`） | `libs/providers/deepgram` | 已完成 | `test_deepgram_stt.py`、`test_deepgram_tts.py` | `libs/providers/deepgram/deepgram_test.go` |
| **Cartesia / ElevenLabs 服务商** | `libs/providers/cartesia`、`libs/providers/elevenlabs` | 已完成 | `test_cartesia_tts.py`、`test_elevenlabs_tts.py` | `libs/providers/cartesia/cartesia_test.go`、`libs/providers/elevenlabs/elevenlabs_test.go` |
| **流式文本与表达标签解析**（`utils/text/`、`expressive/`） | `libs/text` + `libs/text/go` | 已完成 | `test_simple_text_aggregator.py`、`test_english_sentence_aggregation.py`、`test_tagged_llm_text_parser.py` | `libs/text/tests/text_test.rs`、`libs/text/go/text_test.go` |
| **SmartTurn v3 分析器**（`audio/turn/smart_turn/`） | `libs/smartturn` + `libs/smartturn/go` | 已完成 | `test_base_smart_turn_buffer.py` | `libs/smartturn/tests/smartturn_test.rs`、`libs/smartturn/go/smartturn_test.go` |
| **分布式总线（NATS / Valkey）**（`bus/network/`） | `libs/bus/nats`、`libs/bus/valkey` | 已完成 | `test_bus_network.py` | `libs/bus/nats/nats_test.go`、`libs/bus/valkey/valkey_test.go` |
| **OpenTelemetry 延迟观测**（`utils/tracing/`） | `libs/otel` | 已完成 | `test_ttfb_metrics.py`、`test_tracing_context.py` | `libs/otel/observer_test.go` |
| **行为评测框架**（`evals/`） | `libs/eval` | 已完成 | `test_evals_scenario.py`、`test_evals_judge.py`、`test_evals_session.py` | `libs/eval/eval_test.go` |
| **CLI、运行器与示例**（`cli/`、`runner/`、`examples/`） | `apps/pipego`、`examples/voice-bot`、`examples/multi-worker` | 已完成 | `test_runner_run.py` | `apps/pipego/main_test.go` |

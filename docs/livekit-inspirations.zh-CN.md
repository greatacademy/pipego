# LiveKit 与 LiveKit Agents 架构借鉴设计

> [English](livekit-inspirations.md) | 简体中文

> 相关文档：[架构蓝图](architecture.zh-CN.md) · [Pipecat 功能与测试对照表](pipecat-parity.zh-CN.md) · [AGENTS.zh-CN.md](../AGENTS.zh-CN.md)

本文档系统梳理 **LiveKit Server**（Go 分布式 WebRTC SFU 与控制面）与 **LiveKit Agents**（实时对话式 AI 运行时）中值得 PipeGo 借鉴的生产级机制、可靠性模式与语音交互设计，用以在 Pipecat 帧管道内核之上进一步补强 PipeGo 的高并发媒体工程与语音体验。

## 上游参考版本基线

记录本次参考的上游仓库与精确发布版本，便于后续跟踪升级与差异对比：

| 上游参考项目 | 仓库地址 | 参考版本 / Tag | Commit |
| :--- | :--- | :--- | :--- |
| **LiveKit Server** | `https://github.com/livekit/livekit` | `v1.14.1`（2026-12-16） | `8a74bad9688b94282ffb8f511a1f6645738886d1` |
| **LiveKit Agents** | `https://github.com/livekit/agents` | `livekit-agents@1.9.6`（2026-12-18） | `4cd675d71eb01fa5bd030f32eceed1a6efc63714` |

---

## 1. Go 实时媒体与控制面工程模式（`livekit/livekit` `v1.14.1`）

### 1.1 单调 Job Attempt 栅栏、可用性协商与单任务令牌
* **上游参考**：`pkg/agent/worker.go`、`pkg/agent/jobtoken.go`
* **核心机制**：
  * Worker 上报就绪状态并在任务正式启动前通过带超时的可用性协商（`AssignJobTimeout`）确认接单。
  * 每次任务重试通过 `advance(prev, now) = max(now, prev+1)` 单调推进 `JobAttempt`（`FormatJobAttempt(jobID, attempt)`），即使分布式节点存在时钟偏差也能严格定序，并由房间侧拒绝已过期旧尝试的迟到接入。
  * 签发绑定到单次任务尝试的短时效凭证（`CreateJobToken`），收紧会话权限边界。
* **PipeGo 落地点（`libs/worker`、`libs/bus`）**：
  * 在 `libs/worker` 的 Job RPC 请求与总线信封中增加单调 `Attempt` 栅栏字段，防止重试任务的过期结果覆盖新尝试。
  * 在分布式 NATS/Valkey 模式下支持显式 Worker 可用性协商与任务级鉴权元数据。

### 1.2 负载感知节点/Worker 调度与 K8s 优雅排空
* **上游参考**：`pkg/routing/selector/sysload.go`、`pkg/routing/nodestats.go`、`pkg/agent/worker.go`
* **核心机制**：
  * `SystemLoadSelector` 先过滤掉超过 `SysloadLimit`（单核负载阈值）的过载节点，再按可插拔排序与选择策略挑选最空闲节点。
  * 配合 Worker 的 `Draining` 状态，在滚动发布或缩容期间停止接新单，等待在途会话自然结束。
* **PipeGo 落地点（`libs/worker`、`libs/bus/nats`）**：
  * 为 `WorkerRunner` 与 `Registry` 增加可插拔 `LoadFunc` 与 `LoadThreshold`，定期通过总线广播负载心跳。
  * 在 `libs/bus/nats` 中利用 NATS Queue Group（`QueueSubscribe`）实现同类 Worker 水平副本间的负载均衡派单，替代全量广播。

### 1.3 有界 Protobuf 解码预算与溢出级联清理
* **上游参考**：`pkg/utils/protobudget.go`、`pkg/sfu/buffer/factory.go`
* **核心机制**：
  * `UnmarshalProtoBounded` 与 `ValidateProtoJSONBounded` 在反序列化外部 Protobuf/JSON 载荷前先校验 `DecodeBudget`（`MaxFields`、`MaxDepth`、`MaxDecodedBytes`），防止构造恶意深层嵌套或字段爆炸报文引发 CPU/内存 DoS。
  * `buffer.Factory.OnOverflow` 在单会话 SSRC/流表超限时触发传输级清理回调，避免仅仅截断 map 却泄漏底层 SRTP 或传输状态。
* **PipeGo 落地点（`libs/bus/codec.go`、`libs/rtvi`、`libs/transports/*`）**：
  * 对入站 WebSocket/RTVI JSON 帧与分布式 `BusEnvelope` Protobuf 报文统一增加大小、深度与字段数解码预算校验。
  * 为传输层会话表挂载溢出/断连清理钩子，确保异常连接彻底回收资源。

### 1.4 低锁竞争 Go 运行时原语与音频抗丢包机制
* **上游参考**：`pkg/utils/opsqueue.go`、`pkg/utils/changenotifier.go`、`pkg/utils/incrementaldispatcher.go`、`pkg/sfu/pacer/`、`pkg/sfu/redreceiver.go`、`pkg/sfu/playoutdelay.go`
* **核心机制**：
  * `TypedOpsQueue[T]` 将环形 `deque` 与容量为 1 的合并唤醒 channel 结合，并支持 `FlushOnStop`，在不为每个操作起 goroutine 的前提下保持严格 FIFO 执行。
  * `ChangeNotifier` 与 `IncrementalDispatcher` 合并高频状态变更通知，降低锁竞争。
  * 媒体面结合 Opus RED（`redreceiver.go`）冗余抗丢包、有界 RTX 重传预算（`rtxbudget.go`）与 RTP `playoutdelay` 扩展头。
* **PipeGo 落地点（`libs/pipeline`、`libs/transports/webrtc`、`libs/transports/sip`）**：
  * 在高频帧处理热路径用环形队列替代无限增长切片，并把 `AudioPool` 贯穿重采样器与传输读写路径，压低 GC 抖动。
  * 在 `libs/transports/webrtc` 中补齐 Opus RED 冗余与播放延迟扩展提示。

---

## 2. 实时语音 Agent 运行时与可靠性模式（`livekit/agents` `livekit-agents@1.9.6`）

### 2.1 统一轮次控制、虚假打断恢复与反馈词边界
* **上游参考**：`livekit/agents/voice/turn.py`、`livekit/agents/voice/agent_activity.py`、`livekit/agents/voice/speech_handle.py`
* **核心机制**：
  * **虚假打断暂停/恢复（`InterruptionOptions`）**：`resume_false_interruption=True` + `false_interruption_timeout=2.0s`。Bot 播报期间若检测到短暂人声或噪声，先暂停播放而非直接丢弃整段回复；若在超时窗口内恢复静音且无有效转写文本，则无缝续播。
  * **反馈词边界（`backchannel_boundary=(1.0, 1.0)`）**：在 Agent 说话开头与结尾的指定窗口内抑制“嗯、好的”等叠加反馈词触发误打断，同时放行真实打断并保留结尾处的用户转写。
  * **动态端点延迟（`EndpointingOptions`）**：在 `"dynamic"` 模式下使用指数滑动平均（`alpha=0.9`）结合轮次检测模型输出的 `end_of_turn_probability` 与 `backchannel_probability`，在 `min_delay`（0.3–0.5s）与 `max_delay`（2.5–3.0s）间平滑调节静默判停等待。
  * **有界抢跑生成（`PreemptiveGenerationOptions`）**：默认仅抢跑 LLM、关闭 `preemptive_tts`（待轮次确认再启动 TTS 节省合成成本），并用 `max_speech_duration=10.0s` 和单轮 `max_retries=3` 约束推测开销。
  * **用户连续发言上限（`UserTurnLimitOptions`）**：跨连续用户轮次累计 `max_words` 与 `max_duration`，直到 Agent 成功进入 `speaking` 状态才清零，避免超长独白或 VAD 卡死。
  * **`SpeechHandle`**：单次播报的一等句柄对象，统一承载播报完成等待、打断状态与已播时长查询。
* **PipeGo 落地点（`libs/turns`、`libs/pipeline/output_transport.go`）**：
  * 在 `BaseOutputTransport` 增加 `PausePlayback()` / `ResumePlayback()`，并在 `TurnController` 中接入 `FalseInterruptionTimeout` 状态机。
  * 为 `SpeculationGate` 增加 `MaxSpeechDuration` / `MaxRetries` 保护，补充基于 SmartTurn 置信度的动态 EMA 端点延迟及 `UserTurnLimitStrategy`。

### 2.2 覆盖 LLM / STT / TTS / Realtime 的多服务商熔断 `FallbackAdapter`
* **上游参考**：`livekit/agents/llm/fallback_adapter.py`、`livekit/agents/stt/fallback_adapter.py`、`livekit/agents/tts/fallback_adapter.py`、`livekit/agents/llm/realtime_fallback_adapter.py`
* **核心机制**：
  * 将有序服务商列表封装在统一接口之后，具备：
    * `attempt_timeout` 与 **`first_token_timeout`**（即便 HTTP/WebSocket 长连接未断，只要超过首字超时——含思考推理耗时——立即触发故障转移）；
    * `retry_on_chunk_sent=False`（一旦已经向用户输出首块内容则不再重放，避免重复说话）；
    * `sticky` 粘性切换模式（切到备用服务商后持续使用直至其故障，防止主备抖动）；
    * 后台异步健康探测任务，主服务商恢复后自动重新标记可用并发出 `AvailabilityChangedEvent`。
* **PipeGo 落地点（`libs/pipeline`、`libs/providers/*`）**：
  * 在 `ServiceSwitcher` 基础上扩展自动化的 `FallbackProcessor` / `FallbackAdapter`，支持 `AttemptTimeout`、`FirstTokenTimeout`、`Sticky` 与后台恢复探测。

### 2.3 基于音频缓冲余量的 TTS `SentenceStreamPacer`
* **上游参考**：`livekit/agents/tts/stream_pacer.py`
* **核心机制**：
  * 首句立即送往 TTS 以确保最低 TTFA；随后根据已推送但尚未播放完的音频余量（`min_remaining_audio`，如 5.0s）动态缓存后续句子，在余量不足或达到 `max_text_length=300` 时再成批刷新给 TTS。
  * 既显著减少用户中途打断时浪费的 TTS 计费，又让后续文本携带更完整语境从而提升合成韵律质量。
* **PipeGo 落地点（`libs/llm/tts_base.go`、`libs/pipeline/output_transport.go`）**：
  * 在 LLM 文本聚合与 `BaseTTSService` 之间新增可选的 `AudioBudgetPacer`，由 `BaseOutputTransport` 实时反馈待播音频余量。

### 2.4 带失效版本号的预热连接池 `ConnectionPool`
* **上游参考**：`livekit/agents/utils/connection_pool.py`
* **核心机制**：
  * 维护预热好的 WebSocket/HTTP 长连接，并按 `max_session_duration`（可选 `mark_refreshed_on_get`）自动轮换，消除首句交互时的 TLS + WebSocket 握手延迟。
  * 通过 `_invalidations` 版本号处理配置热更新：若握手在途期间音色/模型/参数发生变更，握手完成即刻关闭过期连接；已借出的连接记入 `_retired`，归还时自动安全关闭。
* **PipeGo 落地点（`libs/providers/*`）**：
  * 抽离通用泛型 `ConnectionPool[T]`，供 `deepgram`、`cartesia`、`elevenlabs`、`assemblyai`、`openai`、`google` 等 WebSocket 服务商复用。

### 2.5 等功率淡入淡出 `BackgroundAudioPlayer` 与空闲驻留 `_FillerScheduler`
* **上游参考**：`livekit/agents/voice/background_audio.py`、`livekit/agents/voice/filler_scheduler.py`
* **核心机制**：
  * `BackgroundAudioPlayer` 混入环境底噪（办公室环境音、等待音乐）与状态驱动的思考音效（键盘敲击声），采用 **等功率（`sin`/`cos`）淡入淡出包络** 消除线性渐变的听感折点，且在 `volume == 1.0` 无渐变时走零拷贝快路径。
  * `_FillerScheduler` 在慢工具执行期间先等待会话进入空闲并满足驻留时长 `delay` 才播报安抚语，只要用户/Agent 开口或工具主动上报进度（`reset_dwell()`）便重置计时，并支持 `interval` 与 `max_steps` 控制重复次数。
* **PipeGo 落地点（`libs/audio`、`libs/llm/extensions.go`）**：
  * 为 `LoopMixer` 补齐等功率渐变包络与基于 Agent 状态的背景音/思考音触发器。
  * 升级 `WaitReassuranceProcessor`，加入空闲驻留计时、进度重置（`ResetDwell`）与 `MaxSteps`/`Interval` 节流。

### 2.6 运行时决策护栏 `DecisionGuardrail`（`BlockResponse` / `SteerResponse`）
* **上游参考**：`livekit/agents/beta/guardrail.py`、`livekit/agents/llm/decisions.py`
* **核心机制**：
  * 在 `user_turn`、`agent_sentence`、`agent_turn` 三个生命周期钩子上用轻量决策模型实时审计（可选仅看当前轮次或完整历史），并配置异常策略 `on_error`（`allow` / `block`）。
  * 支持两类动作：`BlockResponse(say=...)` 直接阻断输出并播报安全替代文案；`SteerResponse(instructions=..., tool_calls=..., tool_choice=...)` 仅对本轮注入纠偏指令或强制前置工具调用（并自动绕过未纠偏的抢跑生成）。
* **PipeGo 落地点（`libs/classifiers`、`libs/llm`、`libs/pipeline`）**：
  * 基于 `libs/classifiers` 新增 `GuardrailProcessor`，支持用户轮次、单句流式与完整回复三级钩子的阻断与单轮引导。

### 2.7 Worker 健康检查宽限期、共享 `InferenceExecutor` 与有界去重结构
* **上游参考**：`livekit/agents/worker.py`、`livekit/agents/ipc/inference_proc_executor.py`、`livekit/agents/utils/bounded_dict.py`、`livekit/agents/utils/moving_average.py`
* **核心机制**：
  * **`HEALTH_RECONNECT_GRACE_PERIOD`（30s）**：上游总线/WebSocket 短暂重连期间健康检查仍保持 `200 OK`，超过宽限期才返回 `503`，避免 K8s 误杀正在承接实时通话的 Pod。
  * **滑动平均 CPU 负载（`MovingAverage(5)` @ 0.5s）**与 **长排空超时（`DRAIN_TIMEOUT` 最长 1h）**：过滤瞬时 CPU 毛刺，保障长通话在滚动发布期间零掉话。
  * **共享 `InferenceExecutor`**：将本地 ML 推理（VAD / 轮次检测）集中在节点级共享池，模型权重只加载一次而非按会话倍增（PipeGo 已在 `libs/smartturn/go` 的 `NativeRuntime` 与 `libs/dsp/go` 的编译期 WASM 模块中落地同等共享能力）。
  * **`BoundedDict`**：对会话/观测器内部跟踪表施加上限淘汰，杜绝长时间运行会话内存无限增长。
* **PipeGo 落地点（`libs/worker`、`libs/rtvi`、`libs/pipeline`、`apps/pipego`）**：
  * 用有界环/LRU 去重集合（`BoundedSet`）替换 `rtvi.Observer`、`eval.ConversationRecorder` 与 `SyncParallelPipeline` 中的无界 `map[uint64]struct{}`。
  * 为 `WorkerRunner` 与 `apps/pipego` `/healthz`、`/readyz` 补齐重连宽限期与滑动平均负载指标。

### 2.8 结构化 `SessionReport`、细粒度录制脱敏与链式测试断言
* **上游参考**：`livekit/agents/voice/report.py`、`livekit/agents/voice/agent_session.py`（`RecordingOptions`）、`livekit/agents/voice/run_result.py`
* **核心机制**：
  * `RecordingOptions` 支持按会话独立开关 `audio`、`traces`、`logs` 与敏感信息 `redaction`（脱敏）。
  * `SessionReport` 将完整事件时间线、对话历史、Token/音频用量统计与录音产物打包为统一可导出报告。
  * `RunResult` 提供链式顺序事件断言（`expect.next_event().is_message(...)`、`is_function_call(...)`、`judge(...)`），大幅提升多轮对话与工具调用回归测试可读性。
* **PipeGo 落地点（`libs/eval`、`libs/audio`、`libs/otel`）**：
  * 整合 `ConversationRecorder`、`TokenUsageTracker` 与 OTel 链路数据为统一 `SessionReport`，补充细粒度录制与脱敏开关。
  * 扩展 `libs/eval` 事件匹配器，支持流式链式多轮断言。

---

## 3. PipeGo 借鉴落地优先级矩阵

| 优先级 | 借鉴机制 | 上游来源 | PipeGo 落地实现 | 状态 |
| :--- | :--- | :--- | :--- | :--- |
| **P0** | 虚假打断暂停/恢复 + 反馈词边界 | `livekit/agents` `voice/turn.py` | `libs/turns/livekit_turns.go`、`libs/pipeline/output_transport.go` | 已完成 |
| **P0** | 多服务商 `FallbackAdapter`（`FirstTokenTimeout`、`Sticky`、恢复探测） | `livekit/agents` `{llm,stt,tts}/fallback_adapter.py` | `libs/pipeline/fallback.go` | 已完成 |
| **P0** | Worker 负载平滑、NATS Queue Group 派单、`StartDraining()`、30s 健康宽限 | `livekit/livekit` `pkg/agent/`、`livekit/agents` `worker.py` | `libs/worker/dispatch.go`、`libs/bus/nats/nats.go`、`apps/pipego/serve.go` | 已完成 |
| **P0** | 观测器有界去重 `BoundedSet` + Protobuf `DecodeBudget` | `livekit/livekit` `pkg/utils/protobudget.go`、`livekit/agents` `utils/bounded_dict.py` | `libs/pipeline/ring_utils.go`、`libs/bus/budget.go`、`libs/rtvi/rtvi.go`、`libs/eval/suite.go` | 已完成 |
| **P1** | 音频余量驱动 TTS `SentenceStreamPacer` | `livekit/agents` `tts/stream_pacer.py` | `libs/llm/stream_pacer.go`、`libs/pipeline/output_transport.go` | 已完成 |
| **P1** | 带失效版本号的预热 `ConnectionPool[T]` | `livekit/agents` `utils/connection_pool.py` | `libs/pipeline/conn_pool.go` | 已完成 |
| **P1** | 动态 EMA 端点延迟、有界 `SpeculationGate` 重试、`UserTurnLimit` | `livekit/agents` `voice/turn.py` | `libs/turns/livekit_turns.go`、`libs/turns/speculation.go` | 已完成 |
| **P1** | 运行时 `GuardrailProcessor`（用户/单句/轮次三级阻断与引导） | `livekit/agents` `beta/guardrail.py` | `libs/llm/guardrail.go` | 已完成 |
| **P2** | 等功率淡入淡出 `BackgroundAudioPlayer` + 驻留感知 `FillerScheduler` | `livekit/agents` `voice/{background_audio,filler_scheduler}.py` | `libs/audio/background_audio.go`、`libs/llm/filler.go` | 已完成 |
| **P2** | 单调 `JobAttempt` 栅栏 + 单任务短时效令牌 | `livekit/livekit` `pkg/agent/{worker,jobtoken}.go` | `libs/worker/dispatch.go`、`libs/proto/pipego/bus/v1/bus.proto`、`libs/bus/codec.go` | 已完成 |
| **P2** | `TypedOpsQueue[T]` 环形队列 + Opus RED / playout-delay | `livekit/livekit` `pkg/utils/opsqueue.go`、`pkg/sfu/` | `libs/pipeline/ring_utils.go`、`libs/transports/webrtc/red_playout.go` | 已完成 |
| **P2** | 统一 `SessionReport` + 细粒度 `RecordingOptions` / PII 脱敏 + 链式 `ExpectEvents` | `livekit/agents` `voice/{report,agent_session,run_result}.py` | `libs/eval/session_report.go` | 已完成 |
| **已完成** | 节点级共享本地 ML 运行时（`NativeRuntime` / 编译期 WASM） | `livekit/agents` `ipc/inference_proc_executor.py` | `libs/smartturn/go`、`libs/dsp/go` | 已完成 |
| **已完成** | 基于词级已播时长的打断上下文精准截断 | `livekit/agents` `voice/agent_activity.py` | `libs/llm` | 已完成 |

---

## 4. 上游高价值边界测试用例移植对照表

所有移植用例均在 `CGO_ENABLED=0 go test -race ./...` 下运行，并在时间与并发测试中采用 Go 确定性虚拟时钟 `testing/synctest`：

| 领域 | 上游参考测试文件 | PipeGo 测试套件 | 覆盖的关键边界与不变量 |
| :--- | :--- | :--- | :--- |
| **Protobuf 解码预算** | `livekit/livekit` `pkg/utils/protobudget_test.go` | `libs/bus/budget_test.go` | 预算随大小上限线性缩放、128 KiB 真实 PCM 音频帧无误报放行、空消息放大攻击拦截、深层嵌套 `> MaxDepth` 拦截、未知扩展字段向后兼容、截断报文拒绝 |
| **单调 Attempt、令牌与调度** | `livekit/livekit` `pkg/agent/{jobtoken,worker}_test.go`、`pkg/routing/selector/sysload_test.go` | `libs/worker/dispatch_test.go`、`apps/pipego/main_test.go` | 时钟回拨下 `AdvanceAttempt` 仍单调递增、高并发 `AttemptFence` 竞态安全、`ParseJobAttempt` 非法格式拒绝、错密钥/篡改/过期 `JobTokenIssuer`、`MovingAverage` 窗口滑动、`WorkerHealth` 30s 宽限与排空 `/healthz`+`/readyz`、`SelectLeastLoadedWorker` 全不可用报错 |
| **Opus RED 与播放延迟** | `livekit/livekit` `pkg/sfu/{redreceiver,playoutdelay}_test.go` | `libs/transports/webrtc/red_playout_test.go` | 纯主块与多冗余块编解码、14-bit 最大偏移（`0x3FFF`）与 10-bit 最大块长（`0x3FF`）、越界/截断头与载荷拒绝、`PlayoutDelay` `[0ms, 40950ms]` 边界、10ms 量化、`MinMs > MaxMs` 与短缓冲报错 |
| **预热连接池 `ConnectionPool`** | `livekit/agents` `tests/test_connection_pool.py` | `libs/pipeline/conn_pool_test.go` | `Invalidate` 不误关借出中连接但立刻关空闲连接、`Close()` 精确一次回收未归还的 retired 连接、握手在途被 `Invalidate` 丢弃并重连、`Prewarm` 失败后重试、`MaxSessionDuration` 轮换与 `MarkRefreshedOnGet` 续期 |
| **多服务商 `FallbackProcessor`** | `livekit/agents` `tests/test_llm_fallback.py` | `libs/pipeline/livekit_p0_test.go` | 流挂起触发 `FirstTokenTimeout` 切换、`RetryOnChunkSent=false` 杜绝吐块后重复说话、`RetryOnChunkSent=true` 允许重放、`Sticky=true` vs `Sticky=false` 主恢复后的路由行为、`OnAvailabilityChanged` 状态回调 |
| **`TypedOpsQueue` 与 `BoundedSet`** | `livekit/livekit` `pkg/utils/opsqueue.go`、`livekit/agents` `utils/bounded_dict.py` | `libs/pipeline/livekit_p0_test.go` | `FlushOnStop=true` 严格 FIFO、重复 `Stop()` 幂等、`BoundedSet` 环形淘汰与重新插入已淘汰 key |
| **TTS `SentenceStreamPacer`** | `livekit/agents` `tests/test_stream_pacer_end_input_tail.py` | `libs/llm/livekit_p1_test.go` | 首句直发、音频充裕时后续合批、`MaxTextLength` 强制冲刷、`LLMFullResponseEndFrame` 保留无标点尾句不丢失、`InterruptionFrame` 丢弃旧缓冲不串台 |
| **运行时护栏 `GuardrailProcessor`** | `livekit/agents` `tests/test_guardrail.py` | `libs/llm/livekit_p1_test.go` | `CombineGuardrailDecisions`（首个 `Block` 胜出、`Steer` 拼接指令并合并工具保留首个冲突值）、`agent_sentence` 放行前序安全句并从违规句起止损、评估器异常严格遵循 `OnErrorAllow` / `OnErrorBlock` |
| **驻留安抚 `FillerScheduler`** | `livekit/agents` `tests/test_filler.py` | `libs/llm/livekit_p1_test.go` | 驻留未满不触发、`ResetDwell()` 重置、用户/Bot 说话暂停并重启计时、`InterruptionFrame` 取消在途安抚、`Interval` 与 `MaxSteps` 封顶、`Stop()` 彻底清理定时器无泄漏 |
| **虚假打断与轮次边界** | `livekit/agents` `tests/test_agent_interruptions.py`、`tests/test_user_turn.py` | `libs/turns/livekit_turns_test.go` | 超时恢复续播、`BackchannelBoundaryStart`/`End` 窗口内抑制反馈词与窗口外确认打断、`DynamicEndpointing` 越界置信度截断与 `Reset()`、`UserTurnLimitStrategy` 字数/时长累计仅在 `BotStartedSpeakingFrame` 清零、`SpeculationGate` 重试与时长双上限 |
| **等功率 `BackgroundAudioPlayer`** | `livekit/agents` `tests/test_background_audio_aclose.py` | `libs/audio/background_audio_test.go` | 零拷贝快路径、`sin`/`cos` 等功率中点校验、非循环音频自然播完停止、`StopAmbient()` 淡出环境音同时保留思考音、int16 饱和防溢出 |
| **`SessionReport` 与 `ExpectEvents`** | `livekit/agents` `tests/test_session_options_report.py` | `libs/eval/session_report_test.go` | 时间线 + Token 用量 JSON 导出、跨消息/错误帧/嵌套工具参数 map 与 slice 递归 PII 脱敏（邮箱/SSN/电话/卡号）、`ExpectEvents` 正常与失败断言路径 |

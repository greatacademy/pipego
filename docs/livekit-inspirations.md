# LiveKit & LiveKit Agents Architecture Inspirations

> English | [简体中文](livekit-inspirations.zh-CN.md)

> Related: [Architecture Blueprint](architecture.md) · [Pipecat Parity Matrix](pipecat-parity.md) · [AGENTS.md](../AGENTS.md)

This document catalogs production mechanisms, reliability patterns, and voice-interaction designs from **LiveKit Server** (Go WebRTC SFU & control plane) and **LiveKit Agents** (real-time conversational AI runtime) that complement PipeGo's Pipecat-derived frame-pipeline core.

## Upstream Reference Baselines

Record the exact upstream releases inspected here so future version upgrades can diff against these baselines cleanly:

| Upstream Project | Repository | Release / Tag | Commit |
| :--- | :--- | :--- | :--- |
| **LiveKit Server** | `https://github.com/livekit/livekit` | `v1.14.1` (2026-12-16) | `8a74bad9688b94282ffb8f511a1f6645738886d1` |
| **LiveKit Agents** | `https://github.com/livekit/agents` | `livekit-agents@1.9.6` (2026-12-18) | `4cd675d71eb01fa5bd030f32eceed1a6efc63714` |

---

## 1. Go Media & Control-Plane Patterns (`livekit/livekit` `v1.14.1`)

### 1.1 Monotonic Job Attempts, Availability Negotiation & Per-Job Tokens
* **Upstream reference**: `pkg/agent/worker.go`, `pkg/agent/jobtoken.go`
* **Mechanism**:
  * Workers advertise readiness and negotiate job acceptance with explicit availability timeouts (`AssignJobTimeout`) before a session starts.
  * Each job retry advances a monotonic `JobAttempt` timestamp via `advance(prev, now) = max(now, prev+1)` (`FormatJobAttempt(jobID, attempt)`), ordering job attempts across distributed nodes even under clock skew and allowing rooms to reject stale agent retries.
  * Short-lived per-job credentials (`CreateJobToken`) scope each session tightly to its assigned job/attempt.
* **PipeGo adoption (`libs/worker`, `libs/bus`)**:
  * Add monotonic `Attempt` fencing to `libs/worker` Job RPC requests and bus envelopes so retried jobs cannot overwrite results from a newer attempt.
  * Support explicit worker availability negotiation and per-job scoped auth metadata in distributed NATS/Valkey deployments.

### 1.2 Load-Aware Node/Worker Selection & Graceful K8s Draining
* **Upstream reference**: `pkg/routing/selector/sysload.go`, `pkg/routing/nodestats.go`, `pkg/agent/worker.go`
* **Mechanism**:
  * `SystemLoadSelector` filters out nodes exceeding `SysloadLimit` (per-CPU system load) before selecting the lowest-load candidate via pluggable sort/selection strategies.
  * Combined with worker `Draining` state, overloaded or terminating pods stop receiving new jobs while in-flight sessions finish naturally.
* **PipeGo adoption (`libs/worker`, `libs/bus/nats`)**:
  * Add a pluggable `LoadFunc` + `LoadThreshold` to `WorkerRunner` and `Registry`, publishing periodic load heartbeats over the bus.
  * Leverage NATS Queue Groups (`QueueSubscribe`) for horizontal worker pools so incoming session jobs route to a single healthy, non-draining replica instead of broadcasting.

### 1.3 Bounded Protobuf Decode Budgets & Overflow Teardown
* **Upstream reference**: `pkg/utils/protobudget.go`, `pkg/sfu/buffer/factory.go`
* **Mechanism**:
  * `UnmarshalProtoBounded` and `ValidateProtoJSONBounded` enforce a `DecodeBudget` (`MaxFields`, `MaxDepth`, `MaxDecodedBytes`) before unmarshaling untrusted Protobuf/JSON payloads, preventing CPU/memory amplification DoS attacks.
  * `buffer.Factory.OnOverflow` invokes transport cleanup callbacks whenever per-session SSRC/stream maps exceed safety limits, ensuring capped maps do not leak underlying SRTP/transport state.
* **PipeGo adoption (`libs/bus/codec.go`, `libs/rtvi`, `libs/transports/*`)**:
  * Enforce decode size/depth/field budgets on inbound WebSocket/RTVI JSON frames and distributed `BusEnvelope` Protobuf payloads.
  * Attach overflow/disconnect cleanup hooks on transport-level session registries so malformed or abusive peers tear down cleanly.

### 1.4 Low-Contention Go Runtime Primitives & Audio Loss Resilience
* **Upstream reference**: `pkg/utils/opsqueue.go`, `pkg/utils/changenotifier.go`, `pkg/utils/incrementaldispatcher.go`, `pkg/sfu/pacer/`, `pkg/sfu/redreceiver.go`, `pkg/sfu/playoutdelay.go`
* **Mechanism**:
  * `TypedOpsQueue[T]` pairs a ring-buffer `deque` with a 1-buffered coalesced wake channel and optional `FlushOnStop`, eliminating per-op goroutine overhead while preserving strict FIFO ordering.
  * `ChangeNotifier` and `IncrementalDispatcher` batch high-frequency state updates without lock contention.
  * Audio resilience uses Opus RED (`redreceiver.go`) for packet-loss recovery, bounded RTX retransmission budgets (`rtxbudget.go`), and RTP playout-delay headers (`playoutdelay.go`).
* **PipeGo adoption (`libs/pipeline`, `libs/transports/webrtc`, `libs/transports/sip`)**:
  * Replace unbounded slice queues in hot processor paths with ring-buffer deques and `AudioPool` reuse across resamplers and transport read/write loops to minimize GC pressure.
  * Support Opus RED redundancy and playout-delay hints in `libs/transports/webrtc`.

---

## 2. Voice Agent Runtime & Reliability Patterns (`livekit/agents` `livekit-agents@1.9.6`)

### 2.1 Unified Turn Handling, False Interruption Recovery & Backchannel Boundaries
* **Upstream reference**: `livekit/agents/voice/turn.py`, `livekit/agents/voice/agent_activity.py`, `livekit/agents/voice/speech_handle.py`
* **Mechanism**:
  * **False Interruption Handling (`InterruptionOptions`)**: `resume_false_interruption=True` + `false_interruption_timeout=2.0s`. When tentative user speech/noise occurs during bot playback, playback pauses instead of immediately discarding the utterance; if silence returns without substantive speech within the timeout, playback resumes seamlessly.
  * **Backchannel Boundary (`backchannel_boundary=(1.0, 1.0)`)**: Suppresses overlapping backchannels ("uh-huh", "yeah") within configurable windows at the start/end of an agent turn while still allowing genuine interruptions and preserving trailing user transcripts.
  * **Dynamic Endpointing (`EndpointingOptions`)**: Modulates turn-completion silence delay between `min_delay` (0.3–0.5s) and `max_delay` (2.5–3.0s) using an EMA (`alpha=0.9`) combined with turn-detector `end_of_turn_probability` and `backchannel_probability`.
  * **Bounded Preemptive Generation (`PreemptiveGenerationOptions`)**: Separates `preemptive_tts` (off by default; LLM runs preemptively first, TTS starts on confirmation) and bounds speculative work with `max_speech_duration=10.0s` and `max_retries=3` per turn.
  * **User Turn Limits (`UserTurnLimitOptions`)**: Tracks accumulated `max_words` and `max_duration` across consecutive user turns until the agent successfully transitions to `speaking`, preventing runaway monologues or stuck VAD sessions.
  * **`SpeechHandle`**: First-class per-utterance handle exposing awaitable playout completion, cancellation/interruption state, and exact spoken-duration accounting.
* **PipeGo adoption (`libs/turns`, `libs/pipeline/output_transport.go`)**:
  * Add `PausePlayback()` / `ResumePlayback()` to `BaseOutputTransport` and a `FalseInterruptionTimeout` state machine to `TurnController`.
  * Add `MaxSpeechDuration` and `MaxRetries` guards to `SpeculationGate`, dynamic EMA endpointing modulated by SmartTurn probability, and `UserTurnLimitStrategy`.

### 2.2 Multi-Provider Circuit-Breaker `FallbackAdapter`
* **Upstream reference**: `livekit/agents/llm/fallback_adapter.py`, `livekit/agents/stt/fallback_adapter.py`, `livekit/agents/tts/fallback_adapter.py`, `livekit/agents/llm/realtime_fallback_adapter.py`
* **Mechanism**:
  * Wraps an ordered list of providers behind a unified interface with:
    * `attempt_timeout` and **`first_token_timeout`** (detects hung/stalled streams even while the TCP/WebSocket connection stays alive; reasoning time counts against the budget),
    * `retry_on_chunk_sent=False` (prevents duplicate audio/text once output has started streaming to the user),
    * `sticky` failover mode (stays on the healthy backup until it fails instead of flapping back immediately),
    * asynchronous background health-recovery probes that mark failed providers available again and emit `AvailabilityChangedEvent`.
* **PipeGo adoption (`libs/pipeline`, `libs/providers/*`)**:
  * Extend `ServiceSwitcher` with an automatic `FallbackProcessor` / `FallbackAdapter` supporting `AttemptTimeout`, `FirstTokenTimeout`, `Sticky`, and background recovery probes for LLM, STT, TTS, and Realtime services.

### 2.3 Audio-Budget-Aware TTS `SentenceStreamPacer`
* **Upstream reference**: `livekit/agents/tts/stream_pacer.py`
* **Mechanism**:
  * Sends the first sentence immediately for minimal TTFA, then buffers subsequent LLM sentences and flushes larger batches (up to `max_text_length=300`) only when remaining buffered playback audio drops near `min_remaining_audio` (e.g., 5.0s).
  * Reduces wasted TTS synthesis cost when users interrupt mid-response and improves TTS prosody by giving the model larger multi-sentence context after the opening sentence.
* **PipeGo adoption (`libs/llm/tts_base.go`, `libs/pipeline/output_transport.go`)**:
  * Add an optional `AudioBudgetPacer` between LLM text aggregation and `BaseTTSService`, fed by `BaseOutputTransport`'s remaining queued audio duration.

### 2.4 Pre-Warmed `ConnectionPool` with Invalidation Versioning
* **Upstream reference**: `livekit/agents/utils/connection_pool.py`
* **Mechanism**:
  * Maintains pre-warmed persistent WebSocket/HTTP connections with `max_session_duration` rotation (`mark_refreshed_on_get`), eliminating cold TLS + WebSocket handshakes on the first utterance.
  * Tracks an `_invalidations` generation counter: if runtime settings (voice, model, language) change while a handshake is in flight, the stale socket is closed immediately upon completion; already checked-out sockets are placed in `_retired` and reaped once returned.
* **PipeGo adoption (`libs/providers/*`)**:
  * Extract a shared generic `ConnectionPool[T]` helper for WebSocket STT/TTS providers (`deepgram`, `cartesia`, `elevenlabs`, `assemblyai`, `openai`, `google`) supporting pre-warming, max-age rotation, and settings-change invalidation.

### 2.5 Equal-Power `BackgroundAudioPlayer` & Dwell-Aware `_FillerScheduler`
* **Upstream reference**: `livekit/agents/voice/background_audio.py`, `livekit/agents/voice/filler_scheduler.py`
* **Mechanism**:
  * `BackgroundAudioPlayer` mixes ambient clips (office ambience, hold music) and state-triggered thinking sounds (keyboard typing) using **equal-power (`sin`/`cos`) fade-in/fade-out envelopes** (avoiding audible knees from linear ramps) with a zero-copy fast path when `volume == 1.0` and no fade is active.
  * `_FillerScheduler` waits for the session to be idle for a dwell `delay` before playing filler speech during long-running tools, resets the dwell whenever user/agent speaks or the tool emits progress (`reset_dwell()`), and supports bounded repetition (`interval`, `max_steps`).
* **PipeGo adoption (`libs/audio`, `libs/llm/extensions.go`)**:
  * Upgrade `LoopMixer` with equal-power fade envelopes and state-aware thinking/ambient sound triggers.
  * Upgrade `WaitReassuranceProcessor` with idle-dwell awareness, progress reset (`ResetDwell`), and `MaxSteps` / `Interval` cadence.

### 2.6 Runtime `DecisionGuardrail` (`BlockResponse` / `SteerResponse`)
* **Upstream reference**: `livekit/agents/beta/guardrail.py`, `livekit/agents/llm/decisions.py`
* **Mechanism**:
  * Runs low-latency decision checks at three lifecycle hooks: `user_turn`, `agent_sentence`, and `agent_turn` (scoped to current `turn` or full `history`), with configurable `on_error` (`allow` vs `block`).
  * Returns either `BlockResponse(say=...)` (immediately halts output and speaks a safe replacement) or `SteerResponse(instructions=..., tool_calls=..., tool_choice=...)` (injects single-turn steering instructions or mandatory pre-reply tool calls while automatically bypassing unsteered preemptive generations).
* **PipeGo adoption (`libs/classifiers`, `libs/llm`, `libs/pipeline`)**:
  * Add a `GuardrailProcessor` backed by `libs/classifiers` supporting `user_turn`, `agent_sentence`, and `agent_turn` hooks with `Block` and `Steer` actions.

### 2.7 Worker Health Grace Period, Shared `InferenceExecutor` & Bounded Maps
* **Upstream reference**: `livekit/agents/worker.py`, `livekit/agents/ipc/inference_proc_executor.py`, `livekit/agents/utils/bounded_dict.py`, `livekit/agents/utils/moving_average.py`
* **Mechanism**:
  * **`HEALTH_RECONNECT_GRACE_PERIOD` (30s)**: Keeps HTTP health checks returning `200 OK` during brief upstream bus/WebSocket reconnects so Kubernetes does not needlessly kill pods carrying live calls, only returning `503` if disconnection persists beyond the grace window.
  * **Moving-Average CPU Load (`MovingAverage(5)` @ 0.5s)** & **Long `DRAIN_TIMEOUT` (up to 1h)**: Smooths transient CPU spikes before rejecting jobs and allows long phone calls to finish during rolling updates.
  * **Shared `InferenceExecutor`**: Centralizes local ML inference (VAD / Turn Detector) behind a shared pool so model weights are loaded once per node rather than duplicated per session. (PipeGo already shares a single `NativeRuntime` in `libs/smartturn/go` and compiled `wazero` module in `libs/dsp/go`.)
  * **`BoundedDict`**: Caps per-session / observer tracking maps so multi-hour sessions cannot grow memory unboundedly.
* **PipeGo adoption (`libs/worker`, `libs/rtvi`, `libs/pipeline`, `apps/pipego`)**:
  * Add a bounded ring/LRU deduplication cache (`BoundedSet`) to `rtvi.Observer`, `eval.ConversationRecorder`, and `SyncParallelPipeline` (replacing unbounded `map[uint64]struct{}`).
  * Add `HealthGracePeriod` and moving-average load reporting to `WorkerRunner` and `apps/pipego` `/healthz` + `/readyz`.

### 2.8 Structured `SessionReport`, Granular Recording & Fluent Test Assertions
* **Upstream reference**: `livekit/agents/voice/report.py`, `livekit/agents/voice/agent_session.py` (`RecordingOptions`), `livekit/agents/voice/run_result.py`
* **Mechanism**:
  * `RecordingOptions` toggles `audio`, `traces`, `logs`, and PII `redaction` independently per session.
  * `SessionReport` bundles the full event timeline, conversation history, token/audio usage summary, and recording artifacts into a single exportable bundle.
  * `RunResult` provides fluent sequential event assertions (`expect.next_event().is_message(...)`, `is_function_call(...)`, `judge(...)`) for deterministic unit tests of multi-turn agent flows.
* **PipeGo adoption (`libs/eval`, `libs/audio`, `libs/otel`)**:
  * Add a unified `SessionReport` exporter combining `ConversationRecorder`, `TokenUsageTracker`, and OTel spans, plus PII redaction hooks.
  * Expand `libs/eval` event matchers with fluent sequential turn/tool assertions.

---

## 3. Prioritized Adoption Roadmap for PipeGo

| Priority | Mechanism | Upstream Source | PipeGo Implementation | Status |
| :--- | :--- | :--- | :--- | :--- |
| **P0** | False Interruption pause/resume + backchannel boundary | `livekit/agents` `voice/turn.py` | `libs/turns/livekit_turns.go`, `libs/pipeline/output_transport.go` | Done |
| **P0** | Multi-provider `FallbackAdapter` (`FirstTokenTimeout`, `Sticky`, recovery probes) | `livekit/agents` `{llm,stt,tts}/fallback_adapter.py` | `libs/pipeline/fallback.go` | Done |
| **P0** | Worker load smoothing, NATS Queue Group dispatch, `StartDraining()`, 30s health grace | `livekit/livekit` `pkg/agent/`, `livekit/agents` `worker.py` | `libs/worker/dispatch.go`, `libs/bus/nats/nats.go`, `apps/pipego/serve.go` | Done |
| **P0** | `BoundedSet` for observer/recorder dedup + Protobuf `DecodeBudget` | `livekit/livekit` `pkg/utils/protobudget.go`, `livekit/agents` `utils/bounded_dict.py` | `libs/pipeline/ring_utils.go`, `libs/bus/budget.go`, `libs/rtvi/rtvi.go`, `libs/eval/suite.go` | Done |
| **P1** | Audio-budget `SentenceStreamPacer` for TTS | `livekit/agents` `tts/stream_pacer.py` | `libs/llm/stream_pacer.go`, `libs/pipeline/output_transport.go` | Done |
| **P1** | Pre-warmed `ConnectionPool[T]` with invalidation versioning | `livekit/agents` `utils/connection_pool.py` | `libs/pipeline/conn_pool.go` | Done |
| **P1** | Dynamic EMA endpointing, bounded `SpeculationGate` retries, `UserTurnLimit` | `livekit/agents` `voice/turn.py` | `libs/turns/livekit_turns.go`, `libs/turns/speculation.go` | Done |
| **P1** | Runtime `GuardrailProcessor` (`Block` / `Steer` on user/sentence/turn hooks) | `livekit/agents` `beta/guardrail.py` | `libs/llm/guardrail.go` | Done |
| **P2** | Equal-power fade `BackgroundAudioPlayer` + dwell-aware `FillerScheduler` | `livekit/agents` `voice/{background_audio,filler_scheduler}.py` | `libs/audio/background_audio.go`, `libs/llm/filler.go` | Done |
| **P2** | Monotonic `JobAttempt` fencing + per-job scoped tokens | `livekit/livekit` `pkg/agent/{worker,jobtoken}.go` | `libs/worker/dispatch.go`, `libs/proto/pipego/bus/v1/bus.proto`, `libs/bus/codec.go` | Done |
| **P2** | `TypedOpsQueue[T]` ring-buffer queues + Opus RED / playout-delay | `livekit/livekit` `pkg/utils/opsqueue.go`, `pkg/sfu/` | `libs/pipeline/ring_utils.go`, `libs/transports/webrtc/red_playout.go` | Done |
| **P2** | Unified `SessionReport` + granular `RecordingOptions` / PII redaction + fluent `ExpectEvents` | `livekit/agents` `voice/{report,agent_session,run_result}.py` | `libs/eval/session_report.go` | Done |
| **Done** | Shared per-node local ML runtime (`NativeRuntime` / compiled WASM) | `livekit/agents` `ipc/inference_proc_executor.py` | `libs/smartturn/go`, `libs/dsp/go` | Done |
| **Done** | Word-aligned playout interruption truncation | `livekit/agents` `voice/agent_activity.py` | `libs/llm` | Done |

---

## 4. Ported Edge-Case Test Parity Matrix

All ported tests run under `CGO_ENABLED=0 go test -race ./...` and use Go's deterministic `testing/synctest` virtual clock for timer/concurrency tests:

| Area | Upstream Reference Test(s) | PipeGo Test Suite | Covered Edge Cases & Invariants |
| :--- | :--- | :--- | :--- |
| **Protobuf Decode Budget** | `livekit/livekit` `pkg/utils/protobudget_test.go` | `libs/bus/budget_test.go` | Budget scaling by size limit, large realistic 128 KiB PCM audio accepted without false positives, empty-message amplification rejected, deep nesting `> MaxDepth` rejected, unknown forward-compat fields preserved, truncated wire rejected |
| **Job Attempts, Tokens & Load** | `livekit/livekit` `pkg/agent/{jobtoken,worker}_test.go`, `pkg/routing/selector/sysload_test.go` | `libs/worker/dispatch_test.go`, `apps/pipego/main_test.go` | Clock-rollback monotonic `AdvanceAttempt`, concurrent `AttemptFence` race safety, `ParseJobAttempt` malformed inputs, wrong-secret/tampered/expired `JobTokenIssuer`, `MovingAverage` rollover, `WorkerHealth` 30s grace & draining `/healthz`+`/readyz`, `SelectLeastLoadedWorker` all-ineligible rejection |
| **Opus RED & Playout Delay** | `livekit/livekit` `pkg/sfu/{redreceiver,playoutdelay}_test.go` | `libs/transports/webrtc/red_playout_test.go` | Primary-only & multi-block RED round-trip, max 14-bit offset (`0x3FFF`) & 10-bit length (`0x3FF`), out-of-range/truncated header & body rejection, `PlayoutDelay` `[0ms, 40950ms]` bounds, 10ms quantization, `MinMs > MaxMs` & short-buffer errors |
| **Pre-Warmed `ConnectionPool`** | `livekit/agents` `tests/test_connection_pool.py` | `libs/pipeline/conn_pool_test.go` | Invalidate keeps in-use conn open until Release/Discard, closes idle immediately, `Close()` reaps never-returned retired conns exactly once, in-flight `Acquire`/`Prewarm` handshakes invalidated mid-dial are discarded & redialed, `Prewarm` retries after failure, `MaxSessionDuration` expiry & `MarkRefreshedOnGet` refresh |
| **Multi-Provider `FallbackProcessor`** | `livekit/agents` `tests/test_llm_fallback.py` | `libs/pipeline/livekit_p0_test.go` | `FirstTokenTimeout` failover on stalled stream, `RetryOnChunkSent=false` prevents duplicate output after first chunk, `RetryOnChunkSent=true` replays on backup, `Sticky=true` vs `Sticky=false` after background recovery probe, `OnAvailabilityChanged` callbacks |
| **`TypedOpsQueue` & `BoundedSet`** | `livekit/livekit` `pkg/utils/opsqueue.go`, `livekit/agents` `utils/bounded_dict.py` | `libs/pipeline/livekit_p0_test.go` | FIFO `FlushOnStop=true`, idempotent double `Stop()`, `BoundedSet` ring eviction & re-insertion of evicted keys |
| **TTS `SentenceStreamPacer`** | `livekit/agents` `tests/test_stream_pacer_end_input_tail.py` | `libs/llm/livekit_p1_test.go` | First sentence immediate emit, subsequent batching above `MinRemainingAudio`, `MaxTextLength` forced flush, unpunctuated tail preserved on `LLMFullResponseEndFrame`, `InterruptionFrame` drops stale buffered sentences cleanly |
| **Runtime `GuardrailProcessor`** | `livekit/agents` `tests/test_guardrail.py` | `libs/llm/livekit_p1_test.go` | `CombineGuardrailDecisions` (first `Block` wins, `Steer` joins instructions & merges tools keeping first conflict), `agent_sentence` releases clean opening sentences then halts from failing sentence onward, evaluator errors follow `OnErrorAllow` vs `OnErrorBlock` |
| **Dwell-Aware `FillerScheduler`** | `livekit/agents` `tests/test_filler.py` | `libs/llm/livekit_p1_test.go` | Idle dwell gating, `ResetDwell()` restart, user/bot speaking pauses & restarts dwell, `InterruptionFrame` suppresses pending fillers, `Interval` + `MaxSteps` cap, `Stop()` cancels pending timer without firing |
| **False Interruption & Turn Limits** | `livekit/agents` `tests/test_agent_interruptions.py`, `tests/test_user_turn.py` | `libs/turns/livekit_turns_test.go` | Pause/resume on false interruption timeout, backchannel suppression inside `BackchannelBoundaryStart`/`End` vs confirmation outside boundary, `DynamicEndpointing` EMA clamping & `Reset()`, `UserTurnLimitStrategy` word + duration caps resetting only on `BotStartedSpeakingFrame`, bounded `SpeculationGate` `MaxRetries` & `MaxSpeechDuration` |
| **Equal-Power `BackgroundAudioPlayer`** | `livekit/agents` `tests/test_background_audio_aclose.py` | `libs/audio/background_audio_test.go` | Zero-copy fast path, equal-power `sin`/`cos` midpoint verification, non-looping clip EOF termination, `StopAmbient()` preserving active thinking clip, int16 saturation clamping |
| **`SessionReport` & `ExpectEvents`** | `livekit/agents` `tests/test_session_options_report.py` | `libs/eval/session_report_test.go` | Unified timeline + token usage JSON export, recursive PII redaction (email, SSN, phone, credit card) across messages, error frames, and nested tool argument maps/slices, fluent `ExpectEvents` success & failure paths |

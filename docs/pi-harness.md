# Pi Agent Harness Guide

> English | [简体中文](pi-harness.zh-CN.md)

PipeGo separates real-time multimodal voice pipelines (`frames`, `pipeline`, `turns`, `transports`, `providers`) from stateful coding and tool-executing agents through a provider-neutral **`harness`** layer, with first-class **Pi** integrations across three runtime topologies.

---

## 1. Architecture & Three Runtime Modes

```
harness/                      # [Root module, zero external deps]
│   ├── Backend / Session / Event / UIRequest / UIResponse
│   ├── Processor (Mode A: inline voice -> agent -> TTS)
│   ├── Worker & Delegation Tools (Mode B: fast voice LLM + async background agent)
│   └── RTVIBridge (bidirectional RTVI v1.0 `agent.*` protocol)
└── pi/
    ├── rpc/                  # [Root module, zero external deps] Headless Pi JSONL RPC
    ├── embed/                # [Optional submodule] In-process Pi coding runtime (Go SDK)
    └── durable/              # [Optional submodule] In-process Pi Durable runtime (SQLite/JSONL/Memory)
```

| Package | Go Module | Execution Model | Persistence & Approvals | Best For |
| :--- | :--- | :--- | :--- | :--- |
| **`harness/pi/rpc`** | Root (`github.com/greatacademy/pipego`) | Out-of-process `pi --mode rpc` (stdio subprocess or `--listen` Unix socket daemon) | Managed by external `pi` process (JSONL sessions) | Process isolation, connecting to an existing `pi` daemon, zero extra Go dependencies |
| **`harness/pi/embed`** | Submodule (`.../harness/pi/embed`) | In-process Pi coding runtime (`CGO_ENABLED=0`) | Isolated `AppHome` (`$PIPEGO_HOME/agent`), shared `ModelRuntime` across concurrent sessions, per-session JSONL & in-memory `UIContext` dialogs | Monolithic desktop/local apps, multi-session voice workstations, Go in-process `Extensions` & `BeforeToolCall` hooks |
| **`harness/pi/durable`** | Submodule (`.../harness/pi/durable`) | In-process Pi Durable runtime (`CGO_ENABLED=0`) | Pure-Go SQLite (`modernc.org/sqlite`), crash-recoverable JSONL, or Memory; **parked `BeforeTool` approvals (`GateSleep` + `Signal`) survive full process restarts** | Long-running tasks, crash-recoverable human-in-the-loop approvals, timers/webhooks, durable conversation forking |

> **Zero CGO across all three backends**: Both `harness/pi/embed` and `harness/pi/durable` embed Pi's pure-Go runtime (`github.com/Pi-in-Go/PiG`) and build cleanly with `CGO_ENABLED=0` across Linux, macOS, and Windows.

---

## 2. Two Voice Orchestration Patterns

PipeGo supports both tight inline wiring and decoupled foreground/background execution over the exact same `harness.Session` interface:

### Mode A — Inline Processor (`harness_mode: inline`)
```
Transport Input -> VAD/SmartTurn -> STT -> harness.Processor -> TTS -> Transport Output
                                                 ↕
                                            RTVIBridge
```
- The Pi session directly serves as the pipeline brain, streaming `EventTextDelta` into TTS while routing `EventThinkingDelta`, `EventToolStart/Update/End`, `EventBashUpdate`, and `EventUIRequest` to clients over RTVI `server-message`.
- Configurable barge-in interruption policies (`--harness-interrupt`):
  - `steer` (default): forwards user interruption text mid-turn via `Session.Steer`.
  - `abort`: cancels the active Pi turn immediately via `Session.Abort`.
  - `follow_up`: queues the user utterance for the next turn via `Session.FollowUp`.

### Mode B — Fast Foreground Voice + Async Background Worker (`harness_mode: worker`)
```
Transport Input -> STT -> Fast Voice LLM (+4 Delegation Tools) -> TTS -> Transport Output
                                 ↕ (WorkerBus / Jobs)
                           harness.Worker -> Pi Session
```
- Keeps voice turn latency sub-second with a fast conversational LLM while delegating multi-step file edits, shell commands, or long durable workflows to a background `harness.Worker`.
- `harness.RegisterDelegationTools` auto-registers four tools (`dispatch_agent_task`, `steer_agent_task`, `abort_agent_task`, `get_agent_status`), pushes milestone updates as `agent.task.status`, and speaks completion summaries via `TTSSpeakFrame`.

---

## 3. Home Directory Isolation & Shared `ModelRuntime`

### Isolated `$PIPEGO_HOME` Layout
Embedded Pi modes (`pi-embed` and `pi-durable`) never modify `~/.pi` unless explicitly opted in (`--harness-inherit-pi-home` / `AppHomeConfig.InheritPiHome: true`). Both share one credential store and model catalog under `$PIPEGO_HOME/agent`:

```
$PIPEGO_HOME/
└── agent/
    ├── auth.json             # Shared OAuth & API key credentials (`pipego agent login`)
    ├── models.json           # Shared custom provider/model definitions
    ├── sessions/             # `pi-embed` persisted JSONL session transcripts
    └── durable/
        ├── state.db          # `pi-durable` default pure-Go SQLite transactional store
        └── jsonl/            # Optional JSONL durable store (`--harness-durable-store jsonl`)
```

### Concurrency & Resource Sharing
- **Shared at `Backend` level**: One `ModelRuntime` (auth storage, OAuth token refresh coordination, and model catalog) is lazily initialized and shared across all concurrent sessions, preventing OAuth refresh-token races and cold catalog reloads. Call `backend.Close()` on shutdown to settle in-flight credential writes.
- **Isolated per `Session`**: Each voice connection or workspace tab gets its own `WorkDir`, conversation history, model/thinking selection, `UIContext`, and extension host.

---

## 4. Crash-Recoverable Durable Approvals (`pi-durable`)

When running `harness/pi/durable` with `ApprovalPolicy` (`none`, `risky`, or `all`, or a custom `ApprovalPredicate`):

1. Before a gated tool executes (e.g. `bash` under `risky`), the durable `BeforeTool` hook records approval metadata into the task's committed memo and returns `GateSleep` waiting on a typed approval signal (with a deadline fixed via `MemoCandidate`).
2. The task parks cleanly in SQLite/JSONL, and any connected client immediately receives `agent.ui.request` (`method: "confirm"`).
3. **If the PipeGo process restarts while waiting**: reopening the same `state.db` preserves the parked task. Reconnecting clients automatically receive the pending `agent.ui.request`, and operators can inspect or resolve approvals offline from the CLI.
4. Approving via voice/RTVI (`Session.RespondUI`) or CLI (`pipego agent approve <id>`) delivers the durable signal, waking the task from its exact checkpoint to execute the tool and stream the final answer.

---

## 5. CLI Quick Start (`cmd/pipego`)

### Authenticate & Inspect
```bash
# Authenticate a model provider into $PIPEGO_HOME/agent/auth.json (shared by pi-embed & pi-durable)
pipego agent login openai
pipego agent auth

# Inspect persisted sessions (embed JSONL and/or durable SQLite)
pipego agent sessions --source all

# Inspect or resolve crash-recoverable durable approvals
pipego agent approvals
pipego agent approve <approval-id>
pipego agent deny <approval-id>

# Pass any command directly to the embedded Pi CLI scoped to $PIPEGO_HOME/agent
pipego agent pi models --json
```

### Run Voice Server with a Pi Harness
```bash
# 1. In-process embedded Pi coding harness (Mode A inline)
pipego serve --harness pi-embed --harness-mode inline --model openai/gpt-5

# 2. In-process crash-recoverable Pi Durable harness (Mode B worker + risky tool approval gate)
pipego serve \
  --harness pi-durable \
  --harness-mode worker \
  --harness-durable-store sqlite \
  --harness-approval-policy risky \
  --model anthropic/claude-sonnet-4-5

# 3. Out-of-process Pi JSONL RPC harness (warm Unix socket daemon or stdio subprocess)
pipego serve --harness pi-rpc --harness-rpc-socket /tmp/pi.sock --model openai/gpt-5
```

### Equivalent `bot.yaml` Configuration
```yaml
addr: ":7860"
transport: webrtc
stt: deepgram
tts: cartesia
model: openai/gpt-5
vad_enabled: true
smartturn_enabled: true

harness: pi-durable               # none | pi-embed | pi-durable | pi-rpc
harness_mode: worker              # inline | worker
harness_work_dir: "."
harness_interrupt: steer          # steer | abort | follow_up
harness_durable_store: sqlite     # sqlite | jsonl | memory
harness_approval_policy: risky    # none | risky | all
harness_inherit_pi_home: false
```

---

## 6. Go Library Usage

- **RPC Mode**: see [examples/pi-voice-agent/main.go](../examples/pi-voice-agent/main.go).
- **Embedded Coding Mode**:
  ```go
  backend := piembed.NewBackend(piembed.Config{
      Home: piembed.AppHomeConfig{AppName: "my-voice-app"},
      DefaultModelSpec: "openai/gpt-5",
  })
  defer backend.Close()
  sess, err := backend.Open(ctx, harness.SessionOptions{WorkDir: "/path/to/repo"})
  ```
- **Embedded Durable Mode**:
  ```go
  backend := pidurable.NewBackend(pidurable.Config{
      StorageKind:    pidurable.StorageSQLite,
      StoragePath:    "/path/to/durable/state.db",
      AgentDir:       "/path/to/agent",
      ApprovalPolicy: pidurable.ApprovalRisky,
  })
  defer backend.Close()
  sess, err := backend.Open(ctx, harness.SessionOptions{ResumePath: "conv:2"})
  ```
- **Client UI Protocol**: see [Client Integration Guide §7](client-integration.md#7-agent-harness--desktop-app-ui-protocol-agent-over-rtvi) for the complete RTVI `agent.*` event/command reference and Go `client.AgentClient` helpers.

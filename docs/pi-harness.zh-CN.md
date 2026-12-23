# Pi Agent Harness 使用与架构指南

> [English](pi-harness.md) | 简体中文

Pipego 通过供应商无关的 **`harness`** 抽象层，将实时多模态语音管线（`frames`、`pipeline`、`turns`、`transports`、`providers`）与有状态的编码/工具执行 Agent 解耦，并提供三种不同运行形态的一等 **Pi** 集成。

---

## 1. 架构与三种运行形态

```
harness/                      # [根模块，零外部依赖]
│   ├── Backend / Session / Event / UIRequest / UIResponse
│   ├── Processor（模式 A：语音直连 Agent -> TTS）
│   ├── Worker 与委派工具（模式 B：快速前台语音 LLM + 后台异步 Agent）
│   └── RTVIBridge（双向 RTVI v1.0 `agent.*` 协议桥接）
└── pi/
    ├── rpc/                  # [根模块，零外部依赖] 进程外 Pi JSONL RPC
    ├── embed/                # [可选子模块] 进程内嵌入 Pi 编码运行时（Go SDK）
    └── durable/              # [可选子模块] 进程内嵌入 Pi Durable 运行时（SQLite/JSONL/Memory）
```

| 包 | 所属 Go 模块 | 执行形态 | 持久化与审批模型 | 典型场景 |
| :--- | :--- | :--- | :--- | :--- |
| **`harness/pi/rpc`** | 根模块（`github.com/greatacademy/pipego`） | 进程外 `pi --mode rpc`（stdio 子进程或 `--listen` Unix Socket 守护进程） | 由外部 `pi` 进程管理（JSONL 会话） | 进程强隔离、对接已有 `pi` 守护进程、根模块零额外依赖 |
| **`harness/pi/embed`** | 子模块（`.../harness/pi/embed`） | 进程内嵌入 Pi 编码运行时（`CGO_ENABLED=0`） | 独立隔离 `AppHome`（`$PIPEGO_HOME/agent`），跨并发会话共享 `ModelRuntime`，每会话独立 JSONL 与内存 `UIContext` 弹窗 | 单体桌面/本地应用、多工作区语音编程工作台、进程内 Go 扩展与 `BeforeToolCall` 钩子 |
| **`harness/pi/durable`** | 子模块（`.../harness/pi/durable`） | 进程内嵌入 Pi Durable 运行时（`CGO_ENABLED=0`） | 纯 Go SQLite（`modernc.org/sqlite`）、可恢复 JSONL 或 Memory；**挂起中的 `BeforeTool` 审批（`GateSleep` + `Signal`）跨进程重启不丢失** | 长周期任务、跨重启人工审批流、Webhook/定时唤醒、事务型会话分叉 |

> **全线零 CGO**：`harness/pi/embed` 与 `harness/pi/durable` 均基于 Pi 的纯 Go 运行时（`github.com/Pi-in-Go/PiG`），在 Linux、macOS 与 Windows 上均可 `CGO_ENABLED=0` 纯静态编译。

---

## 2. 两种语音编排模式

三种 Pi 后端实现同一套 `harness.Session` 接口，均无缝支持以下两种编排模式：

### 模式 A — 内联处理器（`harness_mode: inline`）
```
传输层输入 -> VAD/SmartTurn -> STT -> harness.Processor -> TTS -> 传输层输出
                                             ↕
                                        RTVIBridge
```
- Pi 会话直接作为管线主脑，流式输出 `EventTextDelta` 给 TTS 朗读，同时将思考流（`EventThinkingDelta`）、工具卡片（`EventToolStart/Update/End`）、终端输出（`EventBashUpdate`）与审批弹窗（`EventUIRequest`）通过 RTVI `server-message` 推给客户端。
- 支持配置打断策略（`--harness-interrupt`）：
  - `steer`（默认）：用户插话时通过 `Session.Steer` 实时纠偏当前执行；
  - `abort`：通过 `Session.Abort` 立即中止当前轮次；
  - `follow_up`：通过 `Session.FollowUp` 将用户指令排队至本轮结束后执行。

### 模式 B — 快速前台语音 + 后台异步 Worker（`harness_mode: worker`）
```
传输层输入 -> STT -> 快速前台语音 LLM（含 4 个委派工具） -> TTS -> 传输层输出
                             ↕（WorkerBus / Jobs）
                       harness.Worker -> Pi Session
```
- 前台用低延迟对话 LLM 保持毫秒级语音交互，复杂的文件修改、终端命令或长耗时 Durable 工作流交由后台 `harness.Worker` 异步执行。
- `harness.RegisterDelegationTools` 自动注册 4 个工具（`dispatch_agent_task`、`steer_agent_task`、`abort_agent_task`、`get_agent_status`），通过 `agent.task.status` 推送阶段进度，并在完成后经 `TTSSpeakFrame` 语音播报结果。

---

## 3. 主目录隔离与共享 `ModelRuntime`

### 独立的 `$PIPEGO_HOME` 布局
嵌入式 Pi 模式（`pi-embed` 与 `pi-durable`）默认**绝不修改**宿主机 `~/.pi`（除非显式开启 `--harness-inherit-pi-home` / `AppHomeConfig.InheritPiHome: true`）。两者在 `$PIPEGO_HOME/agent` 下共享同一份凭证与模型目录：

```
$PIPEGO_HOME/
└── agent/
    ├── auth.json             # 共享 OAuth / API Key 凭证（`pipego agent login`）
    ├── models.json           # 共享自定义模型配置
    ├── sessions/             # `pi-embed` 持久化 JSONL 会话日志
    └── durable/
        ├── state.db          # `pi-durable` 默认纯 Go SQLite 事务存储
        └── jsonl/            # 可选 JSONL 持久存储（`--harness-durable-store jsonl`）
```

### 并发与资源共享原则
- **`Backend` 级共享**：所有并发会话共享同一份惰性初始化的 `ModelRuntime`（凭证存储、OAuth 刷新协调与模型目录缓存），避免多会话并发刷新 OAuth token 竞争；退出时调用 `backend.Close()` 结算在途凭证写入。
- **`Session` 级隔离**：每个客户端连接或工作区会话拥有独立的 `WorkDir`、对话历史、模型/思考深度配置、`UIContext` 与扩展宿主。

---

## 4. 跨重启可恢复的 Durable 审批门控（`pi-durable`）

在 `harness/pi/durable` 中开启 `ApprovalPolicy`（`none` / `risky` / `all` 或自定义 `ApprovalPredicate`）后：

1. 当模型调用命中风险策略的工具（如 `risky` 策略下的 `bash`）时，Durable `BeforeTool` Hook 将待审批元数据写入任务的持久化 Memo，并返回 `GateSleep` 等待类型化审批信号（通过 `MemoCandidate` 固化超时截止时间）。
2. 工具任务安全挂起至 SQLite/JSONL，同时向在线客户端推送 `agent.ui.request`（`method: "confirm"`）。
3. **即使等待审批期间 Pipego 服务完整重启**：重启打开同一份 `state.db` 后挂起任务完好保留；客户端重连会立即重新收到待确认请求，管理员也可随时通过 CLI 查看并审批。
4. 通过语音/RTVI（`Session.RespondUI`）或 CLI（`pipego agent approve <id>`）下发审批信号后，Durable 调度器从精确 checkpoint 唤醒任务、执行工具并流式输出最终回复。

---

## 5. CLI 快速上手（`cmd/pipego`）

### 凭证认证与运维命令
```bash
# 登录模型提供商并写入 $PIPEGO_HOME/agent/auth.json（pi-embed 与 pi-durable 共享）
pipego agent login openai
pipego agent auth

# 查看已持久化会话（同时支持 embed JSONL 与 durable SQLite）
pipego agent sessions --source all

# 查看或审批跨重启挂起中的 Durable 工具调用
pipego agent approvals
pipego agent approve <approval-id>
pipego agent deny <approval-id>

# 直接透传任意命令至内置 Pi CLI（自动隔离在 $PIPEGO_HOME/agent）
pipego agent pi models --json
```

### 启动带 Pi Harness 的语音服务
```bash
# 1. 进程内嵌入 Pi 编码运行时（模式 A 内联）
pipego serve --harness pi-embed --harness-mode inline --model openai/gpt-5

# 2. 进程内嵌入 Pi Durable 运行时（模式 B 后台 Worker + 风险工具跨重启审批）
pipego serve \
  --harness pi-durable \
  --harness-mode worker \
  --harness-durable-store sqlite \
  --harness-approval-policy risky \
  --model anthropic/claude-sonnet-4-5

# 3. 进程外 Pi JSONL RPC 模式（连接常驻 Unix Socket 或按会话拉起 stdio 子进程）
pipego serve --harness pi-rpc --harness-rpc-socket /tmp/pi.sock --model openai/gpt-5
```

### 等价的 `bot.yaml` 配置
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

## 6. Go 库集成参考

- **RPC 模式示例**：参见 [examples/pi-voice-agent/main.go](../examples/pi-voice-agent/main.go)。
- **进程内嵌入编码模式**：
  ```go
  backend := piembed.NewBackend(piembed.Config{
      Home:             piembed.AppHomeConfig{AppName: "my-voice-app"},
      DefaultModelSpec: "openai/gpt-5",
  })
  defer backend.Close()
  sess, err := backend.Open(ctx, harness.SessionOptions{WorkDir: "/path/to/repo"})
  ```
- **进程内嵌入 Durable 模式**：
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
- **客户端协议**：完整的 RTVI `agent.*` 事件/命令表与 Go `client.AgentClient` 辅助方法参见 [客户端接入指南 §7](client-integration.zh-CN.md#7-agent-harness-与桌面端工作台协议基于-rtvi-agent)。

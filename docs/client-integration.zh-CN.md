# 客户端接入指南

> [English](client-integration.md) | 简体中文

> 相关文档：[架构蓝图](architecture.zh-CN.md) · [Pipecat 功能与测试对照表](pipecat-parity.zh-CN.md) · [LiveKit 架构借鉴设计](livekit-inspirations.zh-CN.md)

PipeGo 完整实现标准 **RTVI**、**SmallWebRTC**、**WebSocket（Protobuf 与 JSON）**、**Daily（`libdaily_core`）**、**MoQ-Lite / Hang** 与 **LiveKit** 线协议。Pipecat 官方全平台客户端 SDK（Web、React、React Native、iOS、Android、C++）以及 LiveKit SDK、PipeGo 纯 Go 客户端均可零改造直接接入。

---

## 1. 客户端与传输层兼容总览

| 客户端 SDK | 平台 / 语言 | 支持的传输层 | 对应 PipeGo 服务端模块 / 模式 |
| :--- | :--- | :--- | :--- |
| **`@pipecat-ai/client-js`** | Web / TypeScript / JS | SmallWebRTC、WebSocket（Protobuf）、Daily、MoQ-Lite/Hang | `pipego serve`（`webrtc`、`ws --ws-serializer protobuf`）、`transports/{daily,moq}` |
| **`@pipecat-ai/client-react`** | React / Next.js | 与 `@pipecat-ai/client-js` 相同 | 同上 |
| **React Native（`@pipecat-ai/react-native-*`）** | iOS & Android（RN） | `RNSmallWebRTCTransport`、`RNDailyTransport` | `pipego serve --transport webrtc`、`transports/daily` |
| **`pipecat-client-ios`** | iOS（Swift） | `SmallWebRTCTransport`、`DailyTransport`、`WebSocketTransport` | `pipego serve`（`webrtc`、`ws --ws-serializer protobuf`）、`transports/daily` |
| **`pipecat-client-android`** | Android（Kotlin） | `SmallWebRTCTransport`、`DailyTransport`、`WebSocketTransport` | `pipego serve`（`webrtc`、`ws --ws-serializer protobuf`）、`transports/daily` |
| **`pipecat-client-cxx`** | Linux / macOS / Windows / 嵌入式（C++17） | `WebSocketTransport`（Protobuf）、`DailyTransport` | `pipego serve --transport ws --ws-serializer protobuf`、`transports/daily` |
| **`client`** | Go 微服务、嵌入式设备、高并发压测 | RTVI WebSocket、SmallWebRTC（Trickle ICE） | `pipego serve`（`ws`、`webrtc`） |
| **LiveKit Client SDKs** | Web、iOS、Android、Flutter、C++、Unity | LiveKit Room（SFU） | `transports/livekit` |

---

## 2. 服务端启动与引导接口

### 2.1 内置 HTTP / WebSocket 服务端（`pipego serve`）

```bash
export OPENAI_API_KEY=...
export DEEPGRAM_API_KEY=...
export CARTESIA_API_KEY=...

# WebRTC（SmallWebRTC）+ 内置调试页 + POST /start
pipego serve \
  --transport webrtc \
  --stt deepgram --llm openai --tts cartesia \
  --vad --smartturn --false-interruption --stream-pacer

# WebSocket + Pipecat 二进制 ProtobufFrameSerializer（供 WebSocketTransport 与 C++ SDK 直连）
pipego serve \
  --transport ws --ws-serializer protobuf \
  --stt deepgram --llm openai --tts cartesia
```

`pipego serve` 默认暴露以下标准端点（均内置 CORS 预检支持）：

| 路由 | 用途 |
| :--- | :--- |
| `POST /start` | Pipecat `startBotAndConnect` 引导接口。接受 `{"transport": "webrtc" \| "websocket", "enableDefaultIceServers": true, "body": {...}}`，返回 `sessionId`、`webrtcUrl`（`/sessions/{sessionId}/api/offer`）及可选 `iceConfig`，或返回 `wsUrl` 与 `ws_url`（`ws(s)://<host>/ws`）。 |
| `POST /api/offer`、`PATCH /api/offer` | 直连 SmallWebRTC SDP Offer/Answer 与 Trickle ICE 候选补丁（同时兼容 `camelCase` 与 `snake_case` 字段）。 |
| `POST / PATCH /sessions/{sessionId}/api/offer` | 由 `POST /start` 颁发的会话级 SmallWebRTC 路由（未知 `sessionId` 返回 `404`）。 |
| `GET /ws` | 直连 RTVI JSON 或 Pipecat Protobuf（`--ws-serializer protobuf`）WebSocket 入口。 |
| `GET /webrtc-ui` | 零构建浏览器语音调试页，无需搭建前端工程即可测试实时对话。 |
| `GET /healthz`、`GET /readyz` | Kubernetes 存活探针（含断线宽限期）与就绪探针（含负载阈值与排空门控）。 |

### 2.2 房间型 / Relay 型原生传输层（嵌入 Go 服务）

- **Daily（`transports/daily`，`daily.NewNativeTransport`）**：通过零 CGO 的 `ebitengine/purego` 加载 `libpipego_daily`（`cd transports/daily/rust && cargo build --release`）和 Daily 官方 `libdaily_core`（从 `daily-co/daily-core-sdk` Releases 下载并通过 `PIPEGO_DAILY_CORE_LIB_PATH` 指定）。以真实 WebRTC 参与者加入 Daily.co 房间，支持会话级自定义音视频轨、参与者音频/视频渲染器、RTVI `app-message`、云端转写、录制和 SIP dial-in/dial-out。
- **MoQ-Lite / Hang（`transports/moq`，`moq.NewNativeTransport`）**：通过 `ebitengine/purego` 加载 `libpipego_moq`（`cd transports/moq/rust && cargo build --release`），直连标准 MoQ Relay（`https://`、`moqt://`、`wss://`），发布标准 `catalog.json`（`audio/data` 48 kHz Opus 含 25 秒生产端前瞻缓冲上限 + `transcript.json.z` `mode: "stream"` 含 `(epoch, seq)` 重放去重）。
- **LiveKit（`transports/livekit`）**：纯 Go `livekit/server-sdk-go/v2` Agent 参与者，直接加入自建或 LiveKit Cloud 房间。

---

## 3. Pipecat 官方全平台客户端 SDK 接入

### 3.1 JavaScript / TypeScript（`@pipecat-ai/client-js`）

根据部署架构选择对应 Transport 插件：

#### SmallWebRTC（单机直连推荐）

PipeGo 的 `transports/webrtc` 完整实现 SmallWebRTC DataChannel 带内信令契约：`"ping: <ts>"` → `"pong: <ts>"` 保活、`signalling` `trackStatus`、`renegotiate` 以及断开时的 `peerLeft`。

```ts
import { PipecatClient } from "@pipecat-ai/client-js";
import { SmallWebRTCTransport } from "@pipecat-ai/small-webrtc-transport";

const client = new PipecatClient({
  transport: new SmallWebRTCTransport({
    webrtcUrl: "http://localhost:7860/api/offer",
  }),
  enableMic: true,
  enableCam: false,
  callbacks: {
    onBotReady: () => console.log("Connected to PipeGo!"),
    onUserTranscript: (t) => console.log("User:", t.text),
    onBotLlmText: (t) => console.log("Bot:", t.text),
  },
});

// 直连，或改用 startBotAndConnect({ endpoint: "http://localhost:7860/start" })
await client.connect();
```

#### WebSocket（`@pipecat-ai/websocket-transport` + `ProtobufFrameSerializer`）

启动服务端时指定 `--ws-serializer protobuf`：

```ts
import { PipecatClient } from "@pipecat-ai/client-js";
import { WebSocketTransport, ProtobufFrameSerializer } from "@pipecat-ai/websocket-transport";

const client = new PipecatClient({
  transport: new WebSocketTransport({
    wsUrl: "ws://localhost:7860/ws",
    serializer: new ProtobufFrameSerializer(),
  }),
  enableMic: true,
});
await client.connect();
```

#### Daily（`@pipecat-ai/daily-transport`）

当 PipeGo 后端通过 `daily.NewNativeTransport` 加入 Daily 房间时：

```ts
import { PipecatClient } from "@pipecat-ai/client-js";
import { DailyTransport } from "@pipecat-ai/daily-transport";

const client = new PipecatClient({
  transport: new DailyTransport(),
  enableMic: true,
});
await client.connect({ url: "https://your-domain.daily.co/room", token: "<meeting-token>" });
```

#### MoQ-Lite / Hang（`@pipecat-ai/moq-transport`）

当 PipeGo 后端通过 `moq.NewNativeTransport` 接入 MoQ Relay 时：

```ts
import { PipecatClient } from "@pipecat-ai/client-js";
import { MoqTransport } from "@pipecat-ai/moq-transport";

const client = new PipecatClient({
  transport: new MoqTransport({
    relayUrl: "https://relay.example.com/anon",
    namespace: "pipego",
    botId: "bot",
    clientId: "client",
  }),
  enableMic: true,
});
await client.connect();
```

---

### 3.2 React（`@pipecat-ai/client-react`）

使用 `PipecatClientProvider` 注入上述任意 Transport 的客户端实例，并挂载 `<PipecatClientAudio />` 播放 Bot 语音：

```tsx
import { useMemo } from "react";
import { PipecatClient } from "@pipecat-ai/client-js";
import { SmallWebRTCTransport } from "@pipecat-ai/small-webrtc-transport";
import {
  PipecatClientProvider,
  PipecatClientAudio,
  usePipecatClient,
} from "@pipecat-ai/client-react";

function VoiceControls() {
  const client = usePipecatClient();
  return (
    <button onClick={() => client?.startBotAndConnect({ endpoint: "http://localhost:7860/start" })}>
      开始语音对话
    </button>
  );
}

export function App() {
  const client = useMemo(
    () => new PipecatClient({ transport: new SmallWebRTCTransport(), enableMic: true }),
    [],
  );
  return (
    <PipecatClientProvider client={client}>
      <VoiceControls />
      <PipecatClientAudio />
    </PipecatClientProvider>
  );
}
```

---

### 3.3 React Native（`@pipecat-ai/react-native-*`）

`@pipecat-ai/client-js` 可搭配 `@pipecat-ai/react-native-small-webrtc-transport`（直连 `pipego serve --transport webrtc`）或 `@pipecat-ai/react-native-daily-transport`（对接 `transports/daily`）：

```ts
import { PipecatClient } from "@pipecat-ai/client-js";
import { RNSmallWebRTCTransport } from "@pipecat-ai/react-native-small-webrtc-transport";

const client = new PipecatClient({
  transport: new RNSmallWebRTCTransport(),
  enableMic: true,
});
await client.startBotAndConnect({ endpoint: "https://your-pipego-host/start" });
```

---

### 3.4 iOS / Swift（`pipecat-client-ios`）

通过 Swift Package Manager 引入 `pipecat-client-ios`，并按需搭配 `pipecat-client-ios-small-webrtc`（直连 `pipego serve`）或 `pipecat-client-ios-daily`（对接 `transports/daily`）：

```swift
import PipecatClientIOS
import PipecatClientIOSSmallWebRTC

let options = PipecatClientOptions(
    transport: SmallWebRTCTransport(),
    enableMic: true,
    enableCam: false
)
let client = PipecatClient(options: options)

let startReq = APIRequest(
    endpoint: URL(string: "https://your-pipego-host/start")!,
    requestData: .object(["transport": .string("webrtc"), "enableDefaultIceServers": .bool(true)])
)
try await client.startBotAndConnect(startBotParams: startReq)
```

若使用 Daily 房间（后端运行 `daily.NewNativeTransport`），将 `SmallWebRTCTransport()` 替换为 `DailyTransport()` 并传入房间 URL 与 Token 即可。

---

### 3.5 Android / Kotlin（`pipecat-client-android`）

引入 `ai.pipecat:client`，并搭配 `ai.pipecat:small-webrtc-transport`（直连 `pipego serve`）或 `ai.pipecat:daily-transport`（对接 `transports/daily`）：

```kotlin
import ai.pipecat.client.PipecatClient
import ai.pipecat.client.PipecatClientOptions
import ai.pipecat.client.small_webrtc_transport.SmallWebRTCTransport
import ai.pipecat.client.types.APIRequest

val client = PipecatClient(
    transport = SmallWebRTCTransport(context),
    options = PipecatClientOptions(callbacks = callbacks, enableMic = true),
)

client.startBotAndConnect(
    APIRequest(
        endpoint = "https://your-pipego-host/start",
        requestData = mapOf("transport" to "webrtc", "enableDefaultIceServers" to true),
    )
)
```

若使用 Daily 房间（后端运行 `daily.NewNativeTransport`），改用 `DailyTransport(context)` 传入房间 URL 与 Token 即可。

---

### 3.6 C++（`pipecat-client-cxx`）

`pipecat-client-cxx` 内置的两种 Transport 均已与 PipeGo 完整互通：

1. **`pipecat::WebSocketTransport`（Protobuf）**：直连 `pipego serve --transport ws --ws-serializer protobuf`（支持 `POST /start` 引导或直连 `ws://<host>:7860/ws`）。
2. **`pipecat::DailyTransport`（`libdaily_core`）**：直接加入由 PipeGo `daily.NewNativeTransport` 托管的 Daily 房间。

```cpp
#include <pipecat/pipecat.h>
#include <pipecat/websocket/transport.h>

pipecat::PipecatClientOptions options;
options.transport = std::make_unique<pipecat::WebSocketTransport>();
options.callbacks = &callbacks;

pipecat::PipecatClient client(std::move(options));

pipecat::APIRequest req;
req.endpoint = "http://localhost:7860/start";
req.request_data = {{"transport", "websocket"}};
client.start_bot_and_connect(req);
client.send_text("Hello from C++!");
```

---

## 4. 纯 Go 客户端与高并发压测库（`client`）

PipeGo 提供零 CGO 的纯 Go 客户端库 `client`，适用于 Go 微服务、机器人/嵌入式 Linux 终端、自动化端到端测试与单机高并发压测：

- **RTVI WebSocket（`client.DialRTVI`）**：
  ```go
  import "github.com/greatacademy/pipego/client"

  c, err := client.DialRTVI(ctx, "ws://localhost:7860/ws", client.RTVIConfig{
      OnBotText: func(text string) { log.Println("Bot:", text) },
  })
  if err != nil {
      log.Fatal(err)
  }
  defer c.Close()

  _ = c.SendText(ctx, "今天东京天气怎么样？")
  ```
- **SmallWebRTC（`client.SmallWebRTCClient`）**：内置 200ms Trickle ICE 候选批发送（`CandidateBatchDelay`）、HTTP 4xx 快速失败（`ErrOfferRefused`）以及防抖动退避（`HeldBackoff`，连接稳定 1s 后重置）。
- **高并发压测（`client.RunLoadTest`）**：可对 `pipego serve` 发起数百路并发会话压测，自动输出建连延迟、首字延迟（TTFT）p50/p95/p99 与错误率。

---

## 5. 多人房间与全球边缘 WebRTC（LiveKit SDK）

使用 `transports/livekit` 部署时，Web、iOS、Android、Flutter、C++、Unity 客户端直接使用 LiveKit 官方客户端 SDK 连接 LiveKit Server，PipeGo 以 Agent 参与者身份加入同一房间即可。

---

## 6. 原生 RTVI JSON WebSocket 协议参考（`/ws`）

任意支持 WebSocket 的语言（Python、Rust、Node.js、`websocat` 等）均可使用标准 RTVI v1.0 JSON 信封直连 `ws://localhost:7860/ws`（默认 JSON 序列化器）：

```json
// Client -> Server
{"label": "rtvi-ai", "type": "client-ready", "id": "1"}
{"label": "rtvi-ai", "type": "send-text", "id": "2", "data": {"content": "你好 PipeGo"}}

// Server -> Client
{"label": "rtvi-ai", "type": "bot-ready", "id": "1", "data": {"version": "1.1.0"}}
{"label": "rtvi-ai", "type": "bot-llm-text", "data": {"text": "你好！请问有什么可以帮您？"}}
```

---

## 7. Agent Harness 与桌面端工作台协议（基于 RTVI `agent.*`）

将 PipeGo 与 Pi Agent Harness（根模块 `harness/pi/rpc`、可选子模块 `harness/pi/embed` 或 `harness/pi/durable`，详见 [Pi Agent Harness 指南](pi-harness.zh-CN.md)）结合时，**无需修改或 fork 任何官方客户端 SDK**。所有 Pipecat 官方 SDK（JS、React、iOS、Android、C++）及 PipeGo Go `client` 均直接通过标准 RTVI v1.0 的 `server-message` / `client-message` 通道收发结构化 `agent.*` 事件：

| 方向 | 子类型（`t`） | 用途 |
| :--- | :--- | :--- |
| 服务端 → 客户端（`server-message`） | `agent.run.start` / `agent.run.settled` | 执行生命周期（含 `aborted` 标记） |
| 服务端 → 客户端（`server-message`） | `agent.thinking.delta` | 可折叠思考过程流（不送 TTS 朗读） |
| 服务端 → 客户端（`server-message`） | `agent.tool.start` / `agent.tool.update` / `agent.tool.end` | 工具调用卡片、代码 diff、输出与耗时 |
| 服务端 → 客户端（`server-message`） | `agent.bash.update` | 实时终端流式输出 |
| 服务端 → 客户端（`server-message`） | `agent.ui.request` | 交互式审批/选择/输入弹窗与状态通知 |
| 服务端 → 客户端（`server-message`） | `agent.task.status` | 模式 B 后台异步任务进度里程碑 |
| 客户端 → 服务端（`client-message`） | `agent.prompt` / `agent.steer` / `agent.follow_up` / `agent.abort` | 文字下发、执行中纠偏（Steer）与即时中止 |
| 客户端 → 服务端（`client-message`） | `agent.ui.response` | 响应待确认的 `agent.ui.request`（允许/拒绝/输入值） |
| 客户端 → 服务端（`client-message`） | `agent.session.list` / `agent.session.switch` / `agent.session.fork` | 侧边栏历史会话列表（源自隔离 `AppHome.SessionDir`）与分支切换 |
| 客户端 → 服务端（`client-message`） | `agent.state` / `agent.stats` / `agent.compact` / `agent.model.set` / `agent.thinking.set` | 模型/思考深度切换、Token/费用监控与上下文压缩 |

Go 客户端可直接使用强类型辅助方法（`client.ParseAgentEvent`、`c.SteerAgent`、`c.ApproveAgentUI`、`c.ListAgentSessions`）；React / 桌面端（Wails、Tauri、Electron）直接使用官方 SDK 的 `useRTVIClientEvent(RTVIEvent.ServerMessage, ...)` 与 `client.sendClientMessage("agent.ui.response", ...)` 即可构建语音与 Agent 执行双通道工作台。

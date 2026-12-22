# 客户端接入指南

> [English](client-integration.md) | 简体中文

> 相关文档：[架构蓝图](architecture.zh-CN.md) · [Pipecat 功能与测试对照表](pipecat-parity.zh-CN.md) · [LiveKit 架构借鉴设计](livekit-inspirations.zh-CN.md)

PipeGo 完整实现标准 **RTVI**、**SmallWebRTC**、**LiveKit Room**、**WebSocket** 与 **MoQ（Media over QUIC）** 线协议，Web、移动端、嵌入式设备与 Go 服务端均可在零厂商锁定的前提下直接接入。

---

## 1. Web / React 接入官方 `@pipecat-ai/client-js`（推荐）

PipeGo 内置与 Pipecat 兼容的 SmallWebRTC 信令接口（`POST /api/offer`、`PATCH /api/offer` Trickle ICE，支持 CORS 预检与 snake_case/camelCase 字段）以及 RTVI DataChannel 协议（`label: "rtvi-ai"`），官方 JS / React / iOS / Android SDK 可**零修改直连 `pipego serve`**。

### 启动 PipeGo 服务端

```bash
export OPENAI_API_KEY=...
export DEEPGRAM_API_KEY=...
export CARTESIA_API_KEY=...

pipego serve \
  --transport webrtc \
  --stt deepgram --llm openai --tts cartesia \
  --vad --smartturn --false-interruption --stream-pacer
```

### 使用 `@pipecat-ai/client-js` + `@pipecat-ai/small-webrtc-transport` 连接

PipeGo 的 `libs/transports/webrtc` 完整实现 SmallWebRTC DataChannel 带内信令契约：
- **带内保活**：收到 `"ping: <ts>"` 自动回复 `"pong: <ts>"`
- **轨道状态信令**：通过 `OnTrackStatus` 回调解码 `signalling` `trackStatus` 消息
- **重协商与优雅离会**：支持 `SendRenegotiate()` 触发 SDP 重协商，并在 `Close()` 时发送 `peerLeft`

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

await client.connect();
```

### 通过 `POST /start` 引导建连（`startBotAndConnect`）

对于使用 `startBotAndConnect` 的 Pipecat Web、iOS（`pipecat-client-ios`）、Android（`pipecat-client-android`）和 C++（`pipecat-client-cxx`）客户端，`pipego serve` 内置了 `POST /start`（支持 CORS 预检）及会话级路由 `/sessions/{sessionId}/api/offer`：

- **WebRTC（`{"transport":"webrtc","enableDefaultIceServers":true}`）**：返回 `sessionId`、`webrtcUrl`（`/sessions/<id>/api/offer`）以及可选 `iceConfig`
- **WebSocket（`{"transport":"websocket"}`）**：同时返回 `sessionId`、`wsUrl` 与 `ws_url`（`ws(s)://<host>/ws`）

### 内置零构建测试页

开发调试阶段无需搭建前端工程，直接在浏览器打开 `http://localhost:7860/webrtc-ui` 即可测试实时语音对话。

---

## 2. 直连 RTVI WebSocket（`/ws`）与 `@pipecat-ai/websocket-transport`

任意语言的 WebSocket 客户端都可直连 `ws://localhost:7860/ws` 收发标准 RTVI JSON 消息：

```json
// Client -> Server
{"label": "rtvi-ai", "type": "client-ready", "id": "1"}
{"label": "rtvi-ai", "type": "send-text", "id": "2", "data": {"content": "你好 PipeGo"}}

// Server -> Client
{"label": "rtvi-ai", "type": "bot-ready", "id": "1", "data": {"version": "1.1.0"}}
{"label": "rtvi-ai", "type": "bot-llm-text", "data": {"text": "你好！请问有什么可以帮您？"}}
```

如需与官方 `@pipecat-ai/websocket-transport`（默认 `ProtobufFrameSerializer`）进行二进制音频 + RTVI 全双工互通，启动服务时指定 `--ws-serializer protobuf`（或使用 `websocket.NewProtobufSerializer`）：

```bash
pipego serve --transport ws --ws-serializer protobuf --stt deepgram --llm openai --tts cartesia
```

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

---

## 3. 纯 Go 客户端与高并发压测库（`libs/client`）

PipeGo 提供零 CGO 的纯 Go 客户端库 `libs/client`，适用于 Go 微服务调用、树莓派/机器人等嵌入式 Linux 终端接入、端到端集成测试以及单机高并发压测：

```go
import "github.com/greatacademy/pipego/libs/client"

c, err := client.DialRTVI(ctx, "ws://localhost:7860/ws", client.RTVIConfig{
    OnBotText: func(text string) { log.Println("Bot:", text) },
})
if err != nil {
    log.Fatal(err)
}
defer c.Close()

_ = c.SendText(ctx, "今天东京天气怎么样？")
```

使用 `client.RunLoadTest(ctx, client.LoadTestConfig{...})` 可对 `pipego serve` 发起数百路并发会话压测，自动统计建连延迟、首字延迟（TTFT）p50/p95/p99 与失败率。

---

## 4. MoQ（Media over QUIC）接入（直连官方 `@pipecat-ai/moq-transport`）

PipeGo 的 `libs/transports/moq`（`moq.NewNativeTransport`）通过零 CGO 的 `ebitengine/purego` 加载 Rust `moq-net` + `hang` + `moq-tokio` 动态库（`libs/transports/moq/rust`），直连标准 MoQ Relay（`https://`、`moqt://`、`wss://`）并发布：
- `catalog.json`（`hang::Catalog`）：声明 `audio/data`（`opus` 48 kHz）与 `transcript.json.z`（`mode: "stream"`）
- `audio/data`：`hang::container::Frame` 带时间戳 Opus 音频流，内置 25 秒生产端前瞻缓冲上限（低于浏览器 30 秒丢帧阈值）
- `transcript.json.z`：基于 `seq` + `epoch` 的断线重放去重水位线（`TranscriptWatermark`）

构建 Rust 桥接库（`cd libs/transports/moq/rust && cargo build --release`）后，浏览器可直接使用官方 `@pipecat-ai/moq-transport` 接入：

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

## 5. 多人房间与全球边缘 WebRTC（Daily `libdaily_core` 与 LiveKit SDK）

- **Daily（`libs/transports/daily` + 官方 Web / iOS / Android / C++ `DailyTransport`）**：
  `daily.NewNativeTransport` 通过零 CGO 的 `ebitengine/purego` 加载 `libpipego_daily`（`cd libs/transports/daily/rust && cargo build --release`）与 Daily 官方 `libdaily_core`（从 `daily-co/daily-core-sdk` Releases 下载并通过 `PIPEGO_DAILY_CORE_LIB_PATH` 指定）。PipeGo 以真实 WebRTC 参与者加入 Daily.co 房间，支持会话级自定义音视频轨、参与者音频/视频渲染器、RTVI `app-message`、转写、录制和 SIP dial-in/dial-out，可与 Pipecat 官方 Web / iOS / Android / C++ `DailyTransport` 直接互通。
- **LiveKit（`libs/transports/livekit` + 官方 LiveKit SDK）**：
  Web、iOS、Android、Flutter、C++、Unity 客户端直接使用 LiveKit 官方客户端 SDK 连接 LiveKit Server，PipeGo 以 Agent 参与者身份加入同一房间即可。

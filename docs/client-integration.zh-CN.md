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

### 内置零构建测试页

开发调试阶段无需搭建前端工程，直接在浏览器打开 `http://localhost:7860/webrtc-ui` 即可测试实时语音对话。

---

## 2. 直连 RTVI WebSocket（`/ws`）

任意语言的 WebSocket 客户端都可直连 `ws://localhost:7860/ws` 收发标准 RTVI JSON 消息：

```json
// Client -> Server
{"label": "rtvi-ai", "type": "client-ready", "id": "1"}
{"label": "rtvi-ai", "type": "send-text", "id": "2", "data": {"content": "你好 PipeGo"}}

// Server -> Client
{"label": "rtvi-ai", "type": "bot-ready", "id": "1", "data": {"version": "1.1.0"}}
{"label": "rtvi-ai", "type": "bot-llm-text", "data": {"text": "你好！请问有什么可以帮您？"}}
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

## 4. 浏览器端 MoQ（Media over QUIC）插件（`sdks/moq-transport`）

面向基于 `libs/transports/moq` 的超低延迟 QUIC/WebTransport 场景，PipeGo 在 `sdks/moq-transport/` 提供零运行时依赖的 TypeScript 插件 `@pipego/moq-transport`，与 Go 端 27 字节大端头二进制帧格式完全字节级对齐，并桥接 RTVI 控制轨：

```ts
import { PipeGoMoQTransport } from "@pipego/moq-transport";

const transport = new PipeGoMoQTransport({
  url: "https://localhost:4433/moq",
  namespace: "pipego/room-1",
  sampleRate: 16000,
});

transport.onMessage((msg) => console.log("RTVI over MoQ:", msg));
await transport.connect();
await transport.sendReadyMessage();
```

---

## 5. 多人房间与全球边缘 WebRTC（LiveKit SDK）

使用 `libs/transports/livekit` 部署时，Web、iOS、Android、Flutter、Unity 客户端直接使用 LiveKit 官方客户端 SDK 连接 LiveKit Server，PipeGo 以 Agent 参与者身份加入同一房间即可。

# Client Integration Guide

> English | [简体中文](client-integration.zh-CN.md)

> Related: [Architecture Blueprint](architecture.md) · [Pipecat Parity Matrix](pipecat-parity.md) · [LiveKit Architecture Inspirations](livekit-inspirations.md)

PipeGo speaks standard **RTVI**, **SmallWebRTC**, **LiveKit Room**, **WebSocket**, and **MoQ (Media over QUIC)** wire contracts so web, mobile, IoT, and Go backend clients can connect with zero vendor lock-in.

---

## 1. Web & React via Official `@pipecat-ai/client-js` (Recommended)

Because PipeGo exposes Pipecat-compatible SmallWebRTC signaling (`POST /api/offer`, `PATCH /api/offer` Trickle ICE with CORS preflight) and the RTVI data-channel protocol (`label: "rtvi-ai"`), official Pipecat JavaScript, React, iOS, and Android SDKs connect directly to `pipego serve` without modification.

### Start PipeGo Server

```bash
export OPENAI_API_KEY=...
export DEEPGRAM_API_KEY=...
export CARTESIA_API_KEY=...

pipego serve \
  --transport webrtc \
  --stt deepgram --llm openai --tts cartesia \
  --vad --smartturn --false-interruption --stream-pacer
```

### Connect with `@pipecat-ai/client-js` + `@pipecat-ai/small-webrtc-transport`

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

### Built-in Zero-Build Playground

For quick testing without a frontend bundler, open `http://localhost:7860/webrtc-ui` in any modern browser.

---

## 2. Direct RTVI WebSocket (`/ws`)

Any WebSocket client (browser `WebSocket`, Python, Go, Rust) can connect to `ws://localhost:7860/ws` and exchange RTVI JSON envelopes:

```json
// Client -> Server
{"label": "rtvi-ai", "type": "client-ready", "id": "1"}
{"label": "rtvi-ai", "type": "send-text", "id": "2", "data": {"content": "Hello PipeGo"}}

// Server -> Client
{"label": "rtvi-ai", "type": "bot-ready", "id": "1", "data": {"version": "1.1.0"}}
{"label": "rtvi-ai", "type": "bot-llm-text", "data": {"text": "Hello! How can I help?"}}
```

---

## 3. Pure-Go Client & Load Testing (`libs/client`)

PipeGo ships a zero-CGO pure-Go client library in `libs/client` for Go microservices, embedded Linux / Raspberry Pi devices, automated end-to-end tests, and high-concurrency load testing:

```go
import "github.com/greatacademy/pipego/libs/client"

c, err := client.DialRTVI(ctx, "ws://localhost:7860/ws", client.RTVIConfig{
    OnBotText: func(text string) { log.Println("Bot:", text) },
})
if err != nil {
    log.Fatal(err)
}
defer c.Close()

_ = c.SendText(ctx, "What is the weather in Tokyo?")
```

For stress-testing `pipego serve` with hundreds of concurrent sessions, use `client.RunLoadTest(ctx, client.LoadTestConfig{...})`, which reports connection latency, time-to-first-token (TTFT) p50/p95/p99, and error rates.

---

## 4. Browser MoQ (Media over QUIC) Plugin (`sdks/moq-transport`)

For ultra-low-latency QUIC/WebTransport deployments backed by `libs/transports/moq`, PipeGo provides a zero-dependency TypeScript transport plugin (`@pipego/moq-transport` under `sdks/moq-transport/`) that implements PipeGo's MoQ binary wire framing (`27`-byte big-endian header + namespace/track/payload) and RTVI control-track bridge:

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

## 5. Multi-Party & Global Edge WebRTC via LiveKit SDKs

When deploying with `libs/transports/livekit`, connect Web, iOS, Android, Flutter, or Unity clients using the official LiveKit Client SDKs directly to your LiveKit Server while PipeGo joins the room as an agent participant.

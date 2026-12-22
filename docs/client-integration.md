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

PipeGo's `libs/transports/webrtc` implements the complete SmallWebRTC DataChannel contract:
- **In-band keep-alive**: responds to `"ping: <ts>"` with `"pong: <ts>"`
- **Track status signalling**: decodes `signalling` `trackStatus` frames via `OnTrackStatus`
- **Renegotiation & graceful teardown**: emits `signalling` `renegotiate` (`SendRenegotiate`) and `peerLeft` (`SendPeerLeft` on `Close`)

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

### Bootstrap via `POST /start` (`startBotAndConnect`)

For Pipecat Web, iOS (`pipecat-client-ios`), Android (`pipecat-client-android`), and C++ (`pipecat-client-cxx`) clients using `startBotAndConnect`, `pipego serve` exposes `POST /start` (with CORS preflight) and session-scoped `/sessions/{sessionId}/api/offer`:

- **WebRTC (`{"transport":"webrtc","enableDefaultIceServers":true}`)**: returns `sessionId`, `webrtcUrl` (`/sessions/<id>/api/offer`), and optional `iceConfig`
- **WebSocket (`{"transport":"websocket"}`)**: returns `sessionId`, `wsUrl`, and `ws_url` (`ws(s)://<host>/ws`)

### Built-in Zero-Build Playground

For quick testing without a frontend bundler, open `http://localhost:7860/webrtc-ui` in any modern browser.

---

## 2. Direct RTVI WebSocket (`/ws`) & `@pipecat-ai/websocket-transport`

Any WebSocket client (browser `WebSocket`, Python, Go, Rust) can connect to `ws://localhost:7860/ws` and exchange RTVI JSON envelopes:

```json
// Client -> Server
{"label": "rtvi-ai", "type": "client-ready", "id": "1"}
{"label": "rtvi-ai", "type": "send-text", "id": "2", "data": {"content": "Hello PipeGo"}}

// Server -> Client
{"label": "rtvi-ai", "type": "bot-ready", "id": "1", "data": {"version": "1.1.0"}}
{"label": "rtvi-ai", "type": "bot-llm-text", "data": {"text": "Hello! How can I help?"}}
```

For full binary audio + RTVI interoperability with the official `@pipecat-ai/websocket-transport` (`ProtobufFrameSerializer`), start PipeGo with `--ws-serializer protobuf` (or `websocket.NewProtobufSerializer`):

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

## 4. MoQ (Media over QUIC) Integration via Official `@pipecat-ai/moq-transport`

PipeGo's `libs/transports/moq` (`moq.NewNativeTransport`) loads the Rust `moq-net` + `hang` + `moq-tokio` shared library (`libs/transports/moq/rust`, zero CGO via `ebitengine/purego`), connecting to standard MoQ relays (`https://`, `moqt://`, `wss://`) and publishing:
- `catalog.json` (`hang::Catalog`) declaring `audio/data` (`opus`, 48 kHz) and `transcript.json.z` (`mode: "stream"`)
- `hang::container::Frame` timestamped Opus audio on `audio/data` with a 25-second producer lookahead cap (safely below the 30-second browser audio-buffer ceiling)
- `seq` + `epoch` deduplicated RTVI messages on `transcript.json.z` (`TranscriptWatermark`)

Build the Rust bridge once (`cd libs/transports/moq/rust && cargo build --release`) and connect directly with the official `@pipecat-ai/moq-transport` browser SDK:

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

## 5. Multi-Party & Global Edge WebRTC via Daily (`libdaily_core`) & LiveKit SDKs

- **Daily (`libs/transports/daily` + official Web / iOS / Android / C++ `DailyTransport`)**:
  `daily.NewNativeTransport` loads `libpipego_daily` (`cd libs/transports/daily/rust && cargo build --release`) and Daily's official `libdaily_core` (from `daily-co/daily-core-sdk` Releases, pointed to via `PIPEGO_DAILY_CORE_LIB_PATH`) with zero CGO via `ebitengine/purego`. PipeGo joins real Daily.co rooms with custom per-session audio/video tracks, per-participant renderers, RTVI `app-message`, transcription, recording, and SIP dial-in/dial-out, interoperating directly with official Pipecat `DailyTransport` clients on Web, iOS, Android, and C++.
- **LiveKit (`libs/transports/livekit` + official LiveKit SDKs)**:
  Connect Web, iOS, Android, Flutter, C++, or Unity clients using the official LiveKit Client SDKs directly to your LiveKit Server while PipeGo joins the room as an agent participant.

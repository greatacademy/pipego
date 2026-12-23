# Client Integration Guide

> English | [简体中文](client-integration.zh-CN.md)

> Related: [Architecture Blueprint](architecture.md) · [Pipecat Parity Matrix](pipecat-parity.md) · [LiveKit Architecture Inspirations](livekit-inspirations.md)

Pipego implements the standard **RTVI**, **SmallWebRTC**, **WebSocket (Protobuf & JSON)**, **Daily (`libdaily_core`)**, **MoQ-Lite / Hang**, and **LiveKit** wire protocols. Official Pipecat client SDKs across Web, React, React Native, iOS, Android, and C++—as well as LiveKit SDKs and Pipego's pure-Go client—connect to Pipego with zero custom protocol forks.

---

## 1. Compatibility Matrix

| Client SDK | Platform / Language | Compatible Transports | Pipego Server Module / Mode |
| :--- | :--- | :--- | :--- |
| **`@pipecat-ai/client-js`** | Web / TypeScript / JS | SmallWebRTC, WebSocket (Protobuf), Daily, MoQ-Lite/Hang | `pipego serve` (`webrtc`, `ws --ws-serializer protobuf`), `transports/{daily,moq}` |
| **`@pipecat-ai/client-react`** | React / Next.js | Same as `@pipecat-ai/client-js` | Same as above |
| **React Native (`@pipecat-ai/react-native-*`)** | iOS & Android (RN) | `RNSmallWebRTCTransport`, `RNDailyTransport` | `pipego serve --transport webrtc`, `transports/daily` |
| **`pipecat-client-ios`** | iOS (Swift) | `SmallWebRTCTransport`, `DailyTransport`, `WebSocketTransport` | `pipego serve` (`webrtc`, `ws --ws-serializer protobuf`), `transports/daily` |
| **`pipecat-client-android`** | Android (Kotlin) | `SmallWebRTCTransport`, `DailyTransport`, `WebSocketTransport` | `pipego serve` (`webrtc`, `ws --ws-serializer protobuf`), `transports/daily` |
| **`pipecat-client-cxx`** | Linux / macOS / Windows / Embedded (C++17) | `WebSocketTransport` (Protobuf), `DailyTransport` | `pipego serve --transport ws --ws-serializer protobuf`, `transports/daily` |
| **`client`** | Go microservices, IoT, load testing | RTVI WebSocket, SmallWebRTC (`Trickle ICE`) | `pipego serve` (`ws`, `webrtc`) |
| **LiveKit Client SDKs** | Web, iOS, Android, Flutter, C++, Unity | LiveKit Room (SFU) | `transports/livekit` |

---

## 2. Server Setup & Bootstrap Endpoints

### 2.1 Built-in HTTP / WebSocket Server (`pipego serve`)

```bash
export OPENAI_API_KEY=...
export DEEPGRAM_API_KEY=...
export CARTESIA_API_KEY=...

# WebRTC (SmallWebRTC) + built-in playground + POST /start
pipego serve \
  --transport webrtc \
  --stt deepgram --llm openai --tts cartesia \
  --vad --smartturn --false-interruption --stream-pacer

# WebSocket with Pipecat binary ProtobufFrameSerializer (for WebSocketTransport & C++ SDK)
pipego serve \
  --transport ws --ws-serializer protobuf \
  --stt deepgram --llm openai --tts cartesia
```

`pipego serve` exposes the following standard endpoints (all with CORS preflight support):

| Route | Purpose |
| :--- | :--- |
| `POST /start` | Pipecat `startBotAndConnect` bootstrap endpoint. Accepts `{"transport": "webrtc" \| "websocket", "enableDefaultIceServers": true, "body": {...}}` and returns `sessionId`, `webrtcUrl` (`/sessions/{sessionId}/api/offer`) + optional `iceConfig`, or `wsUrl` & `ws_url` (`ws(s)://<host>/ws`). |
| `POST /api/offer`, `PATCH /api/offer` | Direct SmallWebRTC SDP Offer/Answer and Trickle ICE candidate patch (supports both `camelCase` and `snake_case` fields). |
| `POST / PATCH /sessions/{sessionId}/api/offer` | Session-scoped SmallWebRTC routes returned by `POST /start` (returns `404` for unknown sessions). |
| `GET /ws` | Direct RTVI JSON or Pipecat Protobuf (`--ws-serializer protobuf`) WebSocket endpoint. |
| `GET /webrtc-ui` | Zero-build browser playground for testing voice sessions without a frontend bundler. |
| `GET /healthz`, `GET /readyz` | Kubernetes liveness (with reconnect grace) and readiness (load + draining gates). |

### 2.2 Native Room & Relay Transports (Embedded in Go Services)

- **Daily (`transports/daily`, `daily.NewNativeTransport`)**: Loads `libpipego_daily` (`cd transports/daily/rust && cargo build --release`) and Daily's official `libdaily_core` (from `daily-co/daily-core-sdk` Releases, configured via `PIPEGO_DAILY_CORE_LIB_PATH`) with zero CGO via `ebitengine/purego`. Joins real Daily.co rooms using per-session custom audio/video tracks, participant renderers, RTVI `app-message`, transcription, recording, and SIP dial-in/dial-out.
- **MoQ-Lite / Hang (`transports/moq`, `moq.NewNativeTransport`)**: Loads `libpipego_moq` (`cd transports/moq/rust && cargo build --release`) via `ebitengine/purego`. Connects to standard MoQ relays (`https://`, `moqt://`, `wss://`) and publishes standard `catalog.json` (`audio/data` 48 kHz Opus with a 25s producer lookahead cap + `transcript.json.z` `mode: "stream"` with `(epoch, seq)` deduplication).
- **LiveKit (`transports/livekit`)**: Pure-Go `livekit/server-sdk-go/v2` agent participant joining any self-hosted or LiveKit Cloud room.

---

## 3. Official Pipecat Client SDKs

### 3.1 JavaScript / TypeScript (`@pipecat-ai/client-js`)

Choose the transport plugin that matches your deployment:

#### SmallWebRTC (Recommended for Direct Single-Server Deployments)

Pipego's `transports/webrtc` implements the full SmallWebRTC DataChannel contract: in-band `"ping: <ts>"` → `"pong: <ts>"` keep-alive, `signalling` `trackStatus`, `renegotiate`, and `peerLeft` on disconnect.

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
    onBotReady: () => console.log("Connected to Pipego!"),
    onUserTranscript: (t) => console.log("User:", t.text),
    onBotLlmText: (t) => console.log("Bot:", t.text),
  },
});

// Direct connect, OR use startBotAndConnect({ endpoint: "http://localhost:7860/start" })
await client.connect();
```

#### WebSocket (`@pipecat-ai/websocket-transport` + `ProtobufFrameSerializer`)

Start Pipego with `--ws-serializer protobuf`:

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

#### Daily (`@pipecat-ai/daily-transport`)

When your Pipego backend joins a Daily room via `daily.NewNativeTransport`:

```ts
import { PipecatClient } from "@pipecat-ai/client-js";
import { DailyTransport } from "@pipecat-ai/daily-transport";

const client = new PipecatClient({
  transport: new DailyTransport(),
  enableMic: true,
});
await client.connect({ url: "https://your-domain.daily.co/room", token: "<meeting-token>" });
```

#### MoQ-Lite / Hang (`@pipecat-ai/moq-transport`)

When your Pipego backend publishes to a MoQ relay via `moq.NewNativeTransport`:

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

### 3.2 React (`@pipecat-ai/client-react`)

Wrap your app in `PipecatClientProvider` with any of the transports above and render `<PipecatClientAudio />` for bot playback:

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
      Start Voice Session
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

### 3.3 React Native (`@pipecat-ai/react-native-*`)

Pair `@pipecat-ai/client-js` with either `@pipecat-ai/react-native-small-webrtc-transport` (against `pipego serve --transport webrtc`) or `@pipecat-ai/react-native-daily-transport` (against `transports/daily`):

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

### 3.4 iOS / Swift (`pipecat-client-ios`)

Add `pipecat-client-ios` together with `pipecat-client-ios-small-webrtc` (for direct `pipego serve`) or `pipecat-client-ios-daily` (for `transports/daily`) via Swift Package Manager:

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

For Daily rooms backed by `daily.NewNativeTransport`, swap `SmallWebRTCTransport()` for `DailyTransport()` and connect with your Daily room URL and meeting token.

---

### 3.5 Android / Kotlin (`pipecat-client-android`)

Add `ai.pipecat:client` with `ai.pipecat:small-webrtc-transport` (for direct `pipego serve`) or `ai.pipecat:daily-transport` (for `transports/daily`):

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

For Daily rooms backed by `daily.NewNativeTransport`, use `DailyTransport(context)` with your Daily room URL and token.

---

### 3.6 C++ (`pipecat-client-cxx`)

`pipecat-client-cxx` supports two built-in transports—both interoperate directly with Pipego:

1. **`pipecat::WebSocketTransport` (Protobuf)**: Connect directly to `pipego serve --transport ws --ws-serializer protobuf` via `POST /start` (`{"transport":"websocket"}`) or directly to `ws://<host>:7860/ws`.
2. **`pipecat::DailyTransport` (`libdaily_core`)**: Join a Daily room hosted by Pipego's `daily.NewNativeTransport`.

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

## 4. Pure-Go Client & Load Testing (`client`)

Pipego ships a zero-CGO pure-Go client library in `client` for Go microservices, embedded Linux / robotics devices, end-to-end tests, and high-concurrency load testing:

- **RTVI WebSocket (`client.DialRTVI`)**:
  ```go
  import "github.com/greatacademy/pipego/client"

  c, err := client.DialRTVI(ctx, "ws://localhost:7860/ws", client.RTVIConfig{
      OnBotText: func(text string) { log.Println("Bot:", text) },
  })
  if err != nil {
      log.Fatal(err)
  }
  defer c.Close()

  _ = c.SendText(ctx, "What is the weather in Tokyo?")
  ```
- **SmallWebRTC (`client.SmallWebRTCClient`)**: Includes 200ms Trickle ICE candidate batching (`CandidateBatchDelay`), fail-fast `ErrOfferRefused` on HTTP 4xx, and anti-flapping `HeldBackoff` (`HeldDuration = 1s`).
- **Concurrency Load Testing (`client.RunLoadTest`)**: Drives hundreds of concurrent sessions against `pipego serve` and reports connection latency, time-to-first-token (TTFT) p50/p95/p99, and error rates.

---

## 5. Multi-Party & Global Edge WebRTC via LiveKit SDKs

When deploying with `transports/livekit`, connect Web, iOS, Android, Flutter, C++, or Unity clients using the official LiveKit Client SDKs directly to your LiveKit Server while Pipego joins the room as an agent participant.

---

## 6. Direct RTVI JSON WebSocket Protocol (`/ws`)

Any language with a WebSocket library (Python, Rust, Node.js, `websocat`) can talk directly to `ws://localhost:7860/ws` (default JSON serializer) using standard RTVI v1.0 envelopes:

```json
// Client -> Server
{"label": "rtvi-ai", "type": "client-ready", "id": "1"}
{"label": "rtvi-ai", "type": "send-text", "id": "2", "data": {"content": "Hello Pipego"}}

// Server -> Client
{"label": "rtvi-ai", "type": "bot-ready", "id": "1", "data": {"version": "1.1.0"}}
{"label": "rtvi-ai", "type": "bot-llm-text", "data": {"text": "Hello! How can I help?"}}
```

---

## 7. Agent Harness & Desktop App UI Protocol (`agent.*` over RTVI)

When pairing Pipego with a Pi Agent Harness (`harness/pi/rpc`, `harness/pi/embed`, or `harness/pi/durable` — see [Pi Agent Harness Guide](pi-harness.md)), **no client SDK fork is required**. Official Pipecat JS/React/iOS/Android/C++ SDKs and Pipego's Go `client` exchange structured `agent.*` events over standard RTVI v1.0 `server-message` / `client-message` channels:

| Direction | Subtype (`t`) | Purpose |
| :--- | :--- | :--- |
| Server → Client (`server-message`) | `agent.run.start` / `agent.run.settled` | Turn lifecycle (including `aborted: true/false`) |
| Server → Client (`server-message`) | `agent.thinking.delta` | Collapsible reasoning stream (kept off TTS) |
| Server → Client (`server-message`) | `agent.tool.start` / `agent.tool.update` / `agent.tool.end` | Live tool cards, diffs, outputs, and execution durations |
| Server → Client (`server-message`) | `agent.bash.update` | Streaming terminal output deltas |
| Server → Client (`server-message`) | `agent.ui.request` | Interactive approval/select/input dialogs and status toasts |
| Server → Client (`server-message`) | `agent.task.status` | Mode B asynchronous background task milestones |
| Client → Server (`client-message`) | `agent.prompt` / `agent.steer` / `agent.follow_up` / `agent.abort` | Text prompts, mid-flight steering, and cancellation |
| Client → Server (`client-message`) | `agent.ui.response` | Answer a pending `agent.ui.request` (`confirmed`, `value`, `cancelled`) |
| Client → Server (`client-message`) | `agent.session.list` / `agent.session.switch` / `agent.session.fork` | Sidebar session history (from isolated `AppHome.SessionDir`) and branching |
| Client → Server (`client-message`) | `agent.state` / `agent.stats` / `agent.compact` / `agent.model.set` / `agent.thinking.set` | Live model, reasoning effort, token/cost meter, and compaction controls |

In Go clients (`client`), use the typed helpers (`client.ParseAgentEvent`, `c.SteerAgent`, `c.ApproveAgentUI`, `c.ListAgentSessions`). In React/Desktop apps (Wails, Tauri, Electron), subscribe via `useRTVIClientEvent(RTVIEvent.ServerMessage, ...)` and send responses with `client.sendClientMessage("agent.ui.response", ...)` to build a unified voice-and-agent workbench.

# `@pipego/moq-transport`

Zero-dependency TypeScript transport plugin for connecting browsers (via `WebTransport`) to PipeGo's Media over QUIC server transport (`libs/transports/moq`) using PipeGo's 27-byte big-endian binary object framing and RTVI control-track bridge.

## Usage

```ts
import { PipeGoMoQTransport } from "@pipego/moq-transport";

const transport = new PipeGoMoQTransport({
  url: "https://localhost:4433/moq",
  namespace: "pipego/room-1",
  sampleRate: 16000,
});

transport.onMessage((msg) => console.log("RTVI:", msg));
transport.onAudio((pcm, sampleRate) => console.log("PCM:", pcm.byteLength, sampleRate));

await transport.connect();
await transport.sendReadyMessage();
```

## Testing

```bash
pnpm --dir sdks/moq-transport test
```

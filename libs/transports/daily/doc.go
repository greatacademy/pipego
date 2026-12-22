// Package daily implements Daily.co room REST management and real-time audio,
// video, RTVI app-message, transcription, recording, and telephony transports:
//   - [RESTClient]: Daily REST v1 API client for rooms and meeting tokens.
//   - [NativeTransport]: full Pipecat-compatible Daily WebRTC room transport
//     backed by Daily's official `libdaily_core` loaded via zero-CGO `purego`
//     (and `libs/transports/daily/rust` bridge).
//   - [Transport]: lightweight WebSocket bridge transport for custom relays/tests.
package daily

// Package moq implements Media over QUIC (MoQ) transports for ultra-low-latency
// audio, video, and transcript pipelines:
//   - [Transport]: lightweight length-prefixed framing over arbitrary QUIC / WebTransport streams.
//   - [NativeTransport]: standard MoQ-Lite / IETF MoQ + Hang (catalog.json, audio/data,
//     transcript.json.z) bridge backed by Rust moq-net + hang + moq-tokio loaded via zero-CGO purego,
//     interoperating directly with @pipecat-ai/moq-transport and @moq/hang clients.
package moq

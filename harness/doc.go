// Package harness defines Pipego's generic Agent Harness contract and voice
// orchestration layer.
//
// Concrete Pi harness integrations live in subpackages so the core layer stays
// provider-neutral and zero-dependency:
//   - harness/pi/rpc: pure-stdlib Pi JSONL RPC backend (stdio subprocess and
//     `--listen` Unix domain socket).
//   - harness/pi/embed (optional submodule): in-process Pi coding SDK backend
//     with isolated monolithic application AppHome directories and shared ModelRuntime.
//   - harness/pi/durable (optional submodule): in-process Pi Durable backend over
//     pure-Go SQLite/JSONL/Memory with crash-recoverable approvals and signals.
//
// Core capabilities in this package:
//   - Backend / Session / Event / UIRequest / UIResponse contracts.
//   - Processor (Mode A): inline pipeline.Processor replacing LLMService with
//     configurable barge-in policies (steer, abort, follow-up).
//   - Worker & Delegation Tools (Mode B): fast-voice / slow-harness async
//     architecture over Pipego's worker, bus, and llm.Context tool registry.
//   - RTVIBridge: bidirectional RTVI v1.0 `agent.*` server/client message
//     bridge for multimodal voice-and-agent Desktop and Web UIs.
package harness

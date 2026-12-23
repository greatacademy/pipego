// Package harness defines PipeGo's generic Agent Harness contract and voice
// orchestration layer.
//
// Concrete harness integrations live in subpackages so the core layer stays
// provider-neutral and zero-dependency:
//   - harness/pig/rpc: pure-stdlib PiG / Pi 1.9.0 JSONL RPC backend (stdio
//     subprocess and `--listen` Unix domain socket).
//   - harness/pig/embed (optional submodule): in-process PiG (`PiG/coding`) Go
//     SDK backend with isolated monolithic application AppHome directories.
//
// Core capabilities in this package:
//   - Backend / Session / Event / UIRequest / UIResponse contracts.
//   - Processor (Mode A): inline pipeline.Processor replacing LLMService with
//     configurable barge-in policies (steer, abort, follow-up).
//   - Worker & Delegation Tools (Mode B): fast-voice / slow-harness async
//     architecture over PipeGo's worker, bus, and llm.Context tool registry.
//   - RTVIBridge: bidirectional RTVI v1.0 `agent.*` server/client message
//     bridge for Codex/ChatGPT-style Desktop and Web UIs.
package harness

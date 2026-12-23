// Package harness bridges long-horizon Agent Harnesses (such as PiG / Pi) into
// PipeGo's real-time voice and multimodal pipelines.
//
// It provides:
//   - AppHome: isolated application home directory management (AgentDir,
//     SessionDir, CacheDir) and JSONL session listing for monolithic desktop
//     and server apps without colliding with ~/.pig.
//   - Backend / Session / Event: a zero-dependency contract for driving any
//     agent harness with Prompt, Steer, FollowUp, Abort, UI dialog approvals,
//     compaction, and session branching.
//   - RPCBackend / RPCSession: a pure-stdlib PiG / Pi 1.9.0 JSONL RPC client
//     supporting both subprocess stdio (`pig --mode rpc`) and shared Unix domain
//     socket daemons (`pig --mode rpc --listen <path>`).
//   - Processor (Mode A): an inline pipeline.Processor replacing LLMService
//     with configurable barge-in policies (abort vs. voice steer).
//   - Worker & Delegation Tools (Mode B): a fast-voice / slow-harness async
//     architecture built on PipeGo's worker, bus, and llm.ToolRegistry.
//   - RTVIBridge: bidirectional RTVI v1.0 `server-message` / `client-message`
//     translation (`agent.*` schema) for rich Codex/ChatGPT-style Desktop UIs.
package harness

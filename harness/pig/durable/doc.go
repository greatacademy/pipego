// Package durable embeds PiG's transactional durable execution runtime
// (`github.com/Pi-in-Go/PiG/durable`) as a PipeGo `harness.Backend`.
//
// Unlike `harness/pig/embed` (which runs PiG's interactive coding-agent SDK
// backed by per-session JSONL transcripts and in-memory UI dialogs), this
// package runs PiG's crash-recoverable durable harness over pure-Go SQLite
// (`modernc.org/sqlite`, zero CGO), JSONL, or in-memory storage. Conversations,
// tool executions, timers, and approval gates (`BeforeTool` -> `GateSleep` +
// `Signal`) persist across full process restarts and resume cleanly from their
// last committed checkpoint.
package durable

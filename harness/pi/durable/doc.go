// Package durable embeds Pi's Go transactional durable execution runtime
// (`github.com/Pi-in-Go/PiG/durable`) as a Pipego `harness.Backend`.
//
// Unlike `harness/pi/embed` (which runs Pi's interactive coding SDK backed by
// per-session JSONL transcripts and in-memory UI dialogs), this package runs
// Pi's crash-recoverable durable harness over pure-Go SQLite
// (`modernc.org/sqlite`, zero CGO), JSONL, or in-memory storage. Conversations,
// tool executions, timers, and approval gates (`BeforeTool` -> `GateSleep` +
// `Signal`) persist across full process restarts and resume cleanly from their
// last committed checkpoint.
package durable

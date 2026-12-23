// Package embed embeds the Go Pi coding runtime (github.com/Pi-in-Go/PiG/coding)
// in-process as an optional, zero-CGO PipeGo harness.Backend submodule.
//
// Because an embedded harness runs inside the host application's own binary
// (such as a monolithic desktop app or server), this package owns isolated
// AppHome directory management (AgentDir, SessionDir, CacheDir) and persisted
// JSONL session listing so host applications never collide with `~/.pi`
// unless explicitly opted in.
package embed

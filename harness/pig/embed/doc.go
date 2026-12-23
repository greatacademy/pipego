// Package embed embeds PiG (github.com/Pi-in-Go/PiG/coding) in-process as an
// optional, zero-CGO PipeGo harness.Backend submodule.
//
// Because an embedded harness runs inside the host application's own binary
// (such as a monolithic desktop app or server), this package owns isolated
// AppHome directory management (AgentDir, SessionDir, CacheDir) and persisted
// JSONL session listing so host applications never collide with `~/.pig`
// unless explicitly opted in.
package embed

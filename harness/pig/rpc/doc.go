// Package rpc implements PipeGo's harness.Backend over PiG / Pi 1.9.0 headless
// JSONL RPC using only the Go standard library (zero external dependencies).
//
// Two transports are supported:
//   - Unix domain socket daemon (`Config.SocketPath != ""`): dials a warm
//     `pig --mode rpc --listen <path>` server with zero cold start per session.
//   - Subprocess stdio (`Config.SocketPath == ""`): spawns `pig --mode rpc`
//     (or upstream `pi --mode rpc`) with optional CLI flags and environment.
package rpc

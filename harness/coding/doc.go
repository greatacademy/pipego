// Package coding embeds PiG (github.com/Pi-in-Go/PiG/coding) in-process as an
// optional, zero-CGO PipeGo harness.Backend submodule.
//
// It isolates the heavy PiG coding-agent dependency graph outside PipeGo's root
// module and enforces first-class AppHome directory isolation so monolithic
// desktop and server applications store their own credentials, settings, skills,
// extensions, and JSONL sessions without colliding with `~/.pig`.
package coding

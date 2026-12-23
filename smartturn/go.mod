module github.com/greatacademy/pipego/smartturn

go 1.27.5

require (
	github.com/ebitengine/purego v0.11.3
	github.com/greatacademy/pipego v0.2.0
	github.com/tetratelabs/wazero v1.12.0
)

require golang.org/x/sys v0.50.0 // indirect

replace github.com/greatacademy/pipego => ..

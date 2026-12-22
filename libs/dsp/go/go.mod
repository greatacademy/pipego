module github.com/greatacademy/pipego/libs/dsp/go

go 1.27.2

require (
	github.com/greatacademy/pipego/libs/audio v0.0.0
	github.com/tetratelabs/wazero v1.12.0
)

require (
	github.com/ebitengine/purego v0.11.3 // indirect
	golang.org/x/sys v0.44.0 // indirect
)

replace github.com/greatacademy/pipego/libs/audio => ../../audio

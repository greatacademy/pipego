module github.com/greatacademy/pipego/examples/turn-management

go 1.27.2

require (
	github.com/greatacademy/pipego/libs/dsp/go v0.0.0
	github.com/greatacademy/pipego/libs/frames v0.0.0
	github.com/greatacademy/pipego/libs/pipeline v0.0.0
	github.com/greatacademy/pipego/libs/smartturn/go v0.0.0
	github.com/greatacademy/pipego/libs/turns v0.0.0
)

require (
	github.com/ebitengine/purego v0.11.3 // indirect
	github.com/greatacademy/pipego/libs/audio v0.0.0 // indirect
	github.com/tetratelabs/wazero v1.12.0 // indirect
	golang.org/x/sys v0.44.0 // indirect
)

replace (
	github.com/greatacademy/pipego/libs/audio => ../../libs/audio
	github.com/greatacademy/pipego/libs/dsp/go => ../../libs/dsp/go
	github.com/greatacademy/pipego/libs/frames => ../../libs/frames
	github.com/greatacademy/pipego/libs/pipeline => ../../libs/pipeline
	github.com/greatacademy/pipego/libs/smartturn/go => ../../libs/smartturn/go
	github.com/greatacademy/pipego/libs/turns => ../../libs/turns
)

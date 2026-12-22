module github.com/greatacademy/pipego/examples/moq-agent

go 1.27.2

require (
	github.com/greatacademy/pipego/libs/audio v0.0.0
	github.com/greatacademy/pipego/libs/frames v0.0.0
	github.com/greatacademy/pipego/libs/pipeline v0.0.0
	github.com/greatacademy/pipego/libs/transports/moq v0.0.0
)

require github.com/ebitengine/purego v0.11.3 // indirect

replace (
	github.com/greatacademy/pipego/libs/audio => ../../libs/audio
	github.com/greatacademy/pipego/libs/frames => ../../libs/frames
	github.com/greatacademy/pipego/libs/pipeline => ../../libs/pipeline
	github.com/greatacademy/pipego/libs/transports/moq => ../../libs/transports/moq
)

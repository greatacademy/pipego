module github.com/greatacademy/pipego/examples/rtvi-client-control

go 1.27.2

require (
	github.com/coder/websocket v1.8.17
	github.com/greatacademy/pipego/libs/frames v0.0.0
	github.com/greatacademy/pipego/libs/pipeline v0.0.0
	github.com/greatacademy/pipego/libs/rtvi v0.0.0
	github.com/greatacademy/pipego/libs/transports/websocket v0.0.0
)

require (
	github.com/ebitengine/purego v0.11.3 // indirect
	github.com/greatacademy/pipego/libs/audio v0.0.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

replace (
	github.com/greatacademy/pipego/libs/audio => ../../libs/audio
	github.com/greatacademy/pipego/libs/frames => ../../libs/frames
	github.com/greatacademy/pipego/libs/pipeline => ../../libs/pipeline
	github.com/greatacademy/pipego/libs/rtvi => ../../libs/rtvi
	github.com/greatacademy/pipego/libs/transports/websocket => ../../libs/transports/websocket
)

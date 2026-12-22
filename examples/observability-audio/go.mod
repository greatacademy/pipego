module github.com/greatacademy/pipego/examples/observability-audio

go 1.27.2

require (
	github.com/greatacademy/pipego/libs/audio v0.0.0
	github.com/greatacademy/pipego/libs/eval v0.0.0
	github.com/greatacademy/pipego/libs/frames v0.0.0
	github.com/greatacademy/pipego/libs/otel v0.0.0
	github.com/greatacademy/pipego/libs/pipeline v0.0.0
)

require (
	github.com/coder/websocket v1.8.17 // indirect
	github.com/ebitengine/purego v0.11.3 // indirect
	github.com/greatacademy/pipego/libs/rtvi v0.0.0 // indirect
	go.opentelemetry.io/otel v1.35.0 // indirect
	go.opentelemetry.io/otel/metric v1.35.0 // indirect
	go.opentelemetry.io/otel/trace v1.35.0 // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
)

replace (
	github.com/greatacademy/pipego/libs/audio => ../../libs/audio
	github.com/greatacademy/pipego/libs/eval => ../../libs/eval
	github.com/greatacademy/pipego/libs/frames => ../../libs/frames
	github.com/greatacademy/pipego/libs/otel => ../../libs/otel
	github.com/greatacademy/pipego/libs/pipeline => ../../libs/pipeline
	github.com/greatacademy/pipego/libs/rtvi => ../../libs/rtvi
)

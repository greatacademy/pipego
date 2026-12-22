module github.com/greatacademy/pipego/libs/providers/azure

go 1.27.2

require (
	github.com/coder/websocket v1.8.17
	github.com/greatacademy/pipego/libs/audio v0.0.0
	github.com/greatacademy/pipego/libs/frames v0.0.0
	github.com/greatacademy/pipego/libs/llm v0.0.0
	github.com/greatacademy/pipego/libs/pipeline v0.0.0
)

require github.com/ebitengine/purego v0.11.3 // indirect

replace (
	github.com/greatacademy/pipego/libs/audio => ../../audio
	github.com/greatacademy/pipego/libs/frames => ../../frames
	github.com/greatacademy/pipego/libs/pipeline => ../../pipeline
	github.com/greatacademy/pipego/libs/proto => ../../proto
)

replace github.com/greatacademy/pipego/libs/llm => ../../llm

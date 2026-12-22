module github.com/greatacademy/pipego/libs/providers/elevenlabs

go 1.27.2

require (
	github.com/coder/websocket v1.8.17
	github.com/greatacademy/pipego/libs/frames v0.0.0
	github.com/greatacademy/pipego/libs/llm v0.0.0
	github.com/greatacademy/pipego/libs/pipeline v0.0.0
)

replace (
	github.com/greatacademy/pipego/libs/frames => ../../frames
	github.com/greatacademy/pipego/libs/llm => ../../llm
	github.com/greatacademy/pipego/libs/pipeline => ../../pipeline
)

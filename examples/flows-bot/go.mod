module github.com/greatacademy/pipego/examples/flows-bot

go 1.27.2

require (
	github.com/greatacademy/pipego/libs/flows v0.0.0
	github.com/greatacademy/pipego/libs/llm v0.0.0
)

require (
	github.com/greatacademy/pipego/libs/frames v0.0.0 // indirect
	github.com/greatacademy/pipego/libs/pipeline v0.0.0 // indirect
)

replace (
	github.com/greatacademy/pipego/libs/flows => ../../libs/flows
	github.com/greatacademy/pipego/libs/frames => ../../libs/frames
	github.com/greatacademy/pipego/libs/llm => ../../libs/llm
	github.com/greatacademy/pipego/libs/pipeline => ../../libs/pipeline
)

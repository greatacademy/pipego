module github.com/greatacademy/pipego/libs/expressive

go 1.27.2

require (
	github.com/greatacademy/pipego/libs/classifiers v0.0.0
	github.com/greatacademy/pipego/libs/frames v0.0.0
	github.com/greatacademy/pipego/libs/llm v0.0.0
	github.com/greatacademy/pipego/libs/pipeline v0.0.0
)

require (
	github.com/ebitengine/purego v0.11.3 // indirect
	github.com/greatacademy/pipego/libs/audio v0.0.0 // indirect
)

replace (
	github.com/greatacademy/pipego/libs/audio => ../audio
	github.com/greatacademy/pipego/libs/classifiers => ../classifiers
	github.com/greatacademy/pipego/libs/frames => ../frames
	github.com/greatacademy/pipego/libs/llm => ../llm
	github.com/greatacademy/pipego/libs/pipeline => ../pipeline
	github.com/greatacademy/pipego/libs/proto => ../proto
)

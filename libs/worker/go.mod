module github.com/greatacademy/pipego/libs/worker

go 1.27.2

require (
	github.com/greatacademy/pipego/libs/bus v0.0.0
	github.com/greatacademy/pipego/libs/frames v0.0.0
	github.com/greatacademy/pipego/libs/pipeline v0.0.0
)

replace (
	github.com/greatacademy/pipego/libs/bus => ../bus
	github.com/greatacademy/pipego/libs/frames => ../frames
	github.com/greatacademy/pipego/libs/pipeline => ../pipeline
)

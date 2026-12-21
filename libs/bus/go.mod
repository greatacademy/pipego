module github.com/greatacademy/pipego/libs/bus

go 1.27.2

require (
	github.com/greatacademy/pipego/libs/frames v0.0.0
	github.com/greatacademy/pipego/libs/pipeline v0.0.0
	github.com/greatacademy/pipego/libs/proto v0.0.0
	google.golang.org/protobuf v1.36.11
)

replace (
	github.com/greatacademy/pipego/libs/frames => ../frames
	github.com/greatacademy/pipego/libs/pipeline => ../pipeline
)

replace github.com/greatacademy/pipego/libs/proto => ../proto

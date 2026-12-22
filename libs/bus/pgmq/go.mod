module github.com/greatacademy/pipego/libs/bus/pgmq

go 1.27.2

require github.com/greatacademy/pipego/libs/bus v0.0.0

require (
	github.com/greatacademy/pipego/libs/frames v0.0.0 // indirect
	github.com/greatacademy/pipego/libs/pipeline v0.0.0 // indirect
	github.com/greatacademy/pipego/libs/proto v0.0.0 // indirect
	google.golang.org/protobuf v1.36.11 // indirect
)

replace (
	github.com/greatacademy/pipego/libs/bus => ..
	github.com/greatacademy/pipego/libs/frames => ../../frames
	github.com/greatacademy/pipego/libs/pipeline => ../../pipeline
	github.com/greatacademy/pipego/libs/proto => ../../proto
)

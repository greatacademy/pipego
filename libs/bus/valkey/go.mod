module github.com/greatacademy/pipego/libs/bus/valkey

go 1.27.2

require (
	github.com/greatacademy/pipego/libs/bus v0.0.0
	github.com/valkey-io/valkey-go v1.0.59
)

require (
	github.com/greatacademy/pipego/libs/frames v0.0.0 // indirect
	github.com/greatacademy/pipego/libs/pipeline v0.0.0 // indirect
	github.com/greatacademy/pipego/libs/proto v0.0.0 // indirect
	golang.org/x/net v0.39.0 // indirect
	golang.org/x/sys v0.44.0 // indirect
	google.golang.org/protobuf v1.36.11 // indirect
)

replace (
	github.com/greatacademy/pipego/libs/bus => ..
	github.com/greatacademy/pipego/libs/frames => ../../frames
	github.com/greatacademy/pipego/libs/pipeline => ../../pipeline
)

replace github.com/greatacademy/pipego/libs/proto => ../../proto

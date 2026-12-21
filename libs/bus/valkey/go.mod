module github.com/greatacademy/pipego/libs/bus/valkey

go 1.27.2

require (
	github.com/greatacademy/pipego/libs/bus v0.0.0
	github.com/valkey-io/valkey-go v1.0.59
)

require (
	github.com/greatacademy/pipego/libs/frames v0.0.0 // indirect
	github.com/greatacademy/pipego/libs/pipeline v0.0.0 // indirect
	golang.org/x/sys v0.31.0 // indirect
)

replace (
	github.com/greatacademy/pipego/libs/bus => ..
	github.com/greatacademy/pipego/libs/frames => ../../frames
	github.com/greatacademy/pipego/libs/pipeline => ../../pipeline
)

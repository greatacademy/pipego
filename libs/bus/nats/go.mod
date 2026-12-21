module github.com/greatacademy/pipego/libs/bus/nats

go 1.27.2

require (
	github.com/greatacademy/pipego/libs/bus v0.0.0
	github.com/nats-io/nats.go v1.41.2
)

require (
	github.com/greatacademy/pipego/libs/frames v0.0.0 // indirect
	github.com/greatacademy/pipego/libs/pipeline v0.0.0 // indirect
	github.com/greatacademy/pipego/libs/proto v0.0.0 // indirect
	github.com/klauspost/compress v1.18.0 // indirect
	github.com/nats-io/nkeys v0.4.11 // indirect
	github.com/nats-io/nuid v1.0.1 // indirect
	golang.org/x/crypto v0.37.0 // indirect
	golang.org/x/sys v0.44.0 // indirect
	google.golang.org/protobuf v1.36.11 // indirect
)

replace (
	github.com/greatacademy/pipego/libs/bus => ..
	github.com/greatacademy/pipego/libs/frames => ../../frames
	github.com/greatacademy/pipego/libs/pipeline => ../../pipeline
)

replace github.com/greatacademy/pipego/libs/proto => ../../proto

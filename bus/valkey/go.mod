module github.com/greatacademy/pipego/bus/valkey

go 1.27.5

require (
	github.com/greatacademy/pipego v0.3.0
	github.com/valkey-io/valkey-go v1.0.81
)

require (
	golang.org/x/sys v0.50.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

replace github.com/greatacademy/pipego => ../..

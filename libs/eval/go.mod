module github.com/greatacademy/pipego/libs/eval

go 1.27.2

require (
	github.com/coder/websocket v1.8.17
	github.com/greatacademy/pipego/libs/frames v0.0.0
	github.com/greatacademy/pipego/libs/pipeline v0.0.0
	github.com/greatacademy/pipego/libs/rtvi v0.0.0
	gopkg.in/yaml.v3 v3.0.1
)

require (
	github.com/kr/pretty v0.3.1 // indirect
	github.com/rogpeppe/go-internal v1.12.0 // indirect
	gopkg.in/check.v1 v1.0.0-20201130134442-10cb98267c6c // indirect
)

replace (
	github.com/greatacademy/pipego/libs/frames => ../frames
	github.com/greatacademy/pipego/libs/pipeline => ../pipeline
)

replace github.com/greatacademy/pipego/libs/rtvi => ../rtvi

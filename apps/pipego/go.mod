module github.com/greatacademy/pipego/apps/pipego

go 1.27.2

require (
	github.com/greatacademy/pipego/libs/eval v0.0.0
	github.com/greatacademy/pipego/libs/frames v0.0.0
	github.com/greatacademy/pipego/libs/pipeline v0.0.0
	github.com/spf13/cobra v1.9.1
)

require (
	github.com/coder/websocket v1.8.17 // indirect
	github.com/greatacademy/pipego/libs/rtvi v0.0.0 // indirect
	github.com/inconshreveable/mousetrap v1.1.0 // indirect
	github.com/kr/text v0.2.0 // indirect
	github.com/spf13/pflag v1.0.6 // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
)

replace (
	github.com/greatacademy/pipego/libs/eval => ../../libs/eval
	github.com/greatacademy/pipego/libs/frames => ../../libs/frames
	github.com/greatacademy/pipego/libs/pipeline => ../../libs/pipeline
)

replace github.com/greatacademy/pipego/libs/rtvi => ../../libs/rtvi

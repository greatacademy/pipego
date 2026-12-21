module github.com/greatacademy/pipego/libs/eval

go 1.27.2

require (
	github.com/greatacademy/pipego/libs/frames v0.0.0
	github.com/greatacademy/pipego/libs/pipeline v0.0.0
	gopkg.in/yaml.v3 v3.0.1
)

replace (
	github.com/greatacademy/pipego/libs/frames => ../frames
	github.com/greatacademy/pipego/libs/pipeline => ../pipeline
)

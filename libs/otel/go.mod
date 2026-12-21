module github.com/greatacademy/pipego/libs/otel

go 1.27.2

require (
	github.com/greatacademy/pipego/libs/frames v0.0.0
	github.com/greatacademy/pipego/libs/pipeline v0.0.0
	go.opentelemetry.io/otel v1.35.0
	go.opentelemetry.io/otel/metric v1.35.0
	go.opentelemetry.io/otel/trace v1.35.0
)

require github.com/stretchr/testify v1.11.1 // indirect

replace (
	github.com/greatacademy/pipego/libs/frames => ../frames
	github.com/greatacademy/pipego/libs/pipeline => ../pipeline
)

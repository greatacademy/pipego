module github.com/greatacademy/pipego/examples/ivr-navigation

go 1.27.2

require (
	github.com/greatacademy/pipego/libs/audio v0.0.0
	github.com/greatacademy/pipego/libs/frames v0.0.0
	github.com/greatacademy/pipego/libs/llm v0.0.0
	github.com/greatacademy/pipego/libs/pipeline v0.0.0
	github.com/greatacademy/pipego/libs/transports/sip v0.0.0
)

require (
	github.com/ebitengine/purego v0.11.3 // indirect
	github.com/emiago/sipgo v0.33.0 // indirect
	github.com/gobwas/httphead v0.1.0 // indirect
	github.com/gobwas/pool v0.2.1 // indirect
	github.com/gobwas/ws v1.3.2 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/icholy/digest v1.1.0 // indirect
	github.com/pion/logging v0.2.4 // indirect
	github.com/pion/randutil v0.1.0 // indirect
	github.com/pion/rtcp v1.2.15 // indirect
	github.com/pion/rtp v1.8.23 // indirect
	github.com/pion/srtp/v3 v3.0.8 // indirect
	github.com/pion/transport/v3 v3.0.8 // indirect
	golang.org/x/sys v0.44.0 // indirect
)

replace (
	github.com/greatacademy/pipego/libs/audio => ../../libs/audio
	github.com/greatacademy/pipego/libs/frames => ../../libs/frames
	github.com/greatacademy/pipego/libs/llm => ../../libs/llm
	github.com/greatacademy/pipego/libs/pipeline => ../../libs/pipeline
	github.com/greatacademy/pipego/libs/transports/sip => ../../libs/transports/sip
)

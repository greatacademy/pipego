module github.com/greatacademy/pipego/examples/voice-bot

go 1.27.2

require (
	github.com/greatacademy/pipego/libs/audio v0.0.0
	github.com/greatacademy/pipego/libs/dsp/go v0.0.0
	github.com/greatacademy/pipego/libs/frames v0.0.0
	github.com/greatacademy/pipego/libs/llm v0.0.0
	github.com/greatacademy/pipego/libs/otel v0.0.0
	github.com/greatacademy/pipego/libs/pipeline v0.0.0
	github.com/greatacademy/pipego/libs/providers/cartesia v0.0.0
	github.com/greatacademy/pipego/libs/providers/deepgram v0.0.0
	github.com/greatacademy/pipego/libs/providers/openai v0.0.0
	github.com/greatacademy/pipego/libs/rtvi v0.0.0
	github.com/greatacademy/pipego/libs/transports/webrtc v0.0.0
	github.com/greatacademy/pipego/libs/transports/websocket v0.0.0
	github.com/greatacademy/pipego/libs/turns v0.0.0
	github.com/greatacademy/pipego/libs/worker v0.0.0
)

require (
	github.com/coder/websocket v1.8.17 // indirect
	github.com/ebitengine/purego v0.11.3 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/greatacademy/pipego/libs/bus v0.0.0 // indirect
	github.com/greatacademy/pipego/libs/proto v0.0.0 // indirect
	github.com/pion/datachannel v1.5.10 // indirect
	github.com/pion/dtls/v3 v3.0.7 // indirect
	github.com/pion/ice/v4 v4.0.10 // indirect
	github.com/pion/interceptor v0.1.41 // indirect
	github.com/pion/logging v0.2.4 // indirect
	github.com/pion/mdns/v2 v2.0.7 // indirect
	github.com/pion/randutil v0.1.0 // indirect
	github.com/pion/rtcp v1.2.15 // indirect
	github.com/pion/rtp v1.8.23 // indirect
	github.com/pion/sctp v1.8.40 // indirect
	github.com/pion/sdp/v3 v3.0.16 // indirect
	github.com/pion/srtp/v3 v3.0.8 // indirect
	github.com/pion/stun/v3 v3.0.0 // indirect
	github.com/pion/transport/v3 v3.0.8 // indirect
	github.com/pion/turn/v4 v4.1.1 // indirect
	github.com/pion/webrtc/v4 v4.1.6 // indirect
	github.com/tetratelabs/wazero v1.12.0 // indirect
	github.com/wlynxg/anet v0.0.5 // indirect
	go.opentelemetry.io/otel v1.35.0 // indirect
	go.opentelemetry.io/otel/metric v1.35.0 // indirect
	go.opentelemetry.io/otel/trace v1.35.0 // indirect
	golang.org/x/crypto v0.37.0 // indirect
	golang.org/x/net v0.39.0 // indirect
	golang.org/x/sys v0.44.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

replace (
	github.com/greatacademy/pipego/libs/audio => ../../libs/audio
	github.com/greatacademy/pipego/libs/bus => ../../libs/bus
	github.com/greatacademy/pipego/libs/dsp/go => ../../libs/dsp/go
	github.com/greatacademy/pipego/libs/frames => ../../libs/frames
	github.com/greatacademy/pipego/libs/llm => ../../libs/llm
	github.com/greatacademy/pipego/libs/otel => ../../libs/otel
	github.com/greatacademy/pipego/libs/pipeline => ../../libs/pipeline
	github.com/greatacademy/pipego/libs/providers/cartesia => ../../libs/providers/cartesia
	github.com/greatacademy/pipego/libs/providers/deepgram => ../../libs/providers/deepgram
	github.com/greatacademy/pipego/libs/providers/openai => ../../libs/providers/openai
	github.com/greatacademy/pipego/libs/rtvi => ../../libs/rtvi
	github.com/greatacademy/pipego/libs/transports/webrtc => ../../libs/transports/webrtc
	github.com/greatacademy/pipego/libs/transports/websocket => ../../libs/transports/websocket
	github.com/greatacademy/pipego/libs/turns => ../../libs/turns
	github.com/greatacademy/pipego/libs/worker => ../../libs/worker
)

replace github.com/greatacademy/pipego/libs/proto => ../../libs/proto

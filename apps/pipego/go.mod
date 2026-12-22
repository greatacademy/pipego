module github.com/greatacademy/pipego/apps/pipego

go 1.27.2

require (
	github.com/greatacademy/pipego/libs/audio v0.0.0
	github.com/greatacademy/pipego/libs/dsp/go v0.0.0
	github.com/greatacademy/pipego/libs/eval v0.0.0
	github.com/greatacademy/pipego/libs/frames v0.0.0
	github.com/greatacademy/pipego/libs/llm v0.0.0
	github.com/greatacademy/pipego/libs/pipeline v0.0.0
	github.com/greatacademy/pipego/libs/providers/anthropic v0.0.0
	github.com/greatacademy/pipego/libs/providers/assemblyai v0.0.0
	github.com/greatacademy/pipego/libs/providers/aws v0.0.0
	github.com/greatacademy/pipego/libs/providers/azure v0.0.0
	github.com/greatacademy/pipego/libs/providers/cartesia v0.0.0
	github.com/greatacademy/pipego/libs/providers/deepgram v0.0.0
	github.com/greatacademy/pipego/libs/providers/elevenlabs v0.0.0
	github.com/greatacademy/pipego/libs/providers/google v0.0.0
	github.com/greatacademy/pipego/libs/providers/openai v0.0.0
	github.com/greatacademy/pipego/libs/providers/openaicompat v0.0.0
	github.com/greatacademy/pipego/libs/providers/speechextra v0.0.0
	github.com/greatacademy/pipego/libs/rtvi v0.0.0
	github.com/greatacademy/pipego/libs/smartturn/go v0.0.0
	github.com/greatacademy/pipego/libs/transports/local v0.0.0
	github.com/greatacademy/pipego/libs/transports/sip v0.0.0
	github.com/greatacademy/pipego/libs/transports/webrtc v0.0.0
	github.com/greatacademy/pipego/libs/transports/websocket v0.0.0
	github.com/greatacademy/pipego/libs/turns v0.0.0
	github.com/greatacademy/pipego/libs/worker v0.0.0
	github.com/spf13/cobra v1.9.1
	gopkg.in/yaml.v3 v3.0.1
)

require (
	github.com/coder/websocket v1.8.17 // indirect
	github.com/ebitengine/purego v0.11.3 // indirect
	github.com/emiago/sipgo v0.33.0 // indirect
	github.com/gobwas/httphead v0.1.0 // indirect
	github.com/gobwas/pool v0.2.1 // indirect
	github.com/gobwas/ws v1.3.2 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/greatacademy/pipego/libs/bus v0.0.0 // indirect
	github.com/greatacademy/pipego/libs/proto v0.0.0 // indirect
	github.com/icholy/digest v1.1.0 // indirect
	github.com/inconshreveable/mousetrap v1.1.0 // indirect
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
	github.com/spf13/pflag v1.0.6 // indirect
	github.com/tetratelabs/wazero v1.12.0 // indirect
	github.com/wlynxg/anet v0.0.5 // indirect
	golang.org/x/crypto v0.37.0 // indirect
	golang.org/x/net v0.39.0 // indirect
	golang.org/x/sys v0.44.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

replace (
	github.com/greatacademy/pipego/libs/audio => ../../libs/audio
	github.com/greatacademy/pipego/libs/dsp/go => ../../libs/dsp/go
	github.com/greatacademy/pipego/libs/eval => ../../libs/eval
	github.com/greatacademy/pipego/libs/frames => ../../libs/frames
	github.com/greatacademy/pipego/libs/llm => ../../libs/llm
	github.com/greatacademy/pipego/libs/pipeline => ../../libs/pipeline
	github.com/greatacademy/pipego/libs/proto => ../../libs/proto
	github.com/greatacademy/pipego/libs/providers/anthropic => ../../libs/providers/anthropic
	github.com/greatacademy/pipego/libs/providers/assemblyai => ../../libs/providers/assemblyai
	github.com/greatacademy/pipego/libs/providers/aws => ../../libs/providers/aws
	github.com/greatacademy/pipego/libs/providers/azure => ../../libs/providers/azure
	github.com/greatacademy/pipego/libs/providers/cartesia => ../../libs/providers/cartesia
	github.com/greatacademy/pipego/libs/providers/deepgram => ../../libs/providers/deepgram
	github.com/greatacademy/pipego/libs/providers/elevenlabs => ../../libs/providers/elevenlabs
	github.com/greatacademy/pipego/libs/providers/google => ../../libs/providers/google
	github.com/greatacademy/pipego/libs/providers/openai => ../../libs/providers/openai
	github.com/greatacademy/pipego/libs/providers/openaicompat => ../../libs/providers/openaicompat
	github.com/greatacademy/pipego/libs/providers/speechextra => ../../libs/providers/speechextra
	github.com/greatacademy/pipego/libs/rtvi => ../../libs/rtvi
	github.com/greatacademy/pipego/libs/smartturn/go => ../../libs/smartturn/go
	github.com/greatacademy/pipego/libs/transports/local => ../../libs/transports/local
	github.com/greatacademy/pipego/libs/transports/sip => ../../libs/transports/sip
	github.com/greatacademy/pipego/libs/transports/webrtc => ../../libs/transports/webrtc
	github.com/greatacademy/pipego/libs/transports/websocket => ../../libs/transports/websocket
	github.com/greatacademy/pipego/libs/turns => ../../libs/turns
)

replace github.com/greatacademy/pipego/libs/worker => ../../libs/worker

replace github.com/greatacademy/pipego/libs/bus => ../../libs/bus

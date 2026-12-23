module github.com/greatacademy/pipego/examples

go 1.27.5

require (
	github.com/coder/websocket v1.8.17
	github.com/greatacademy/pipego v0.2.0
	github.com/greatacademy/pipego/dsp v0.2.0
	github.com/greatacademy/pipego/smartturn v0.2.0
	github.com/greatacademy/pipego/transports/sip v0.2.0
	github.com/greatacademy/pipego/transports/webrtc v0.2.0
)

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/ebitengine/purego v0.11.3 // indirect
	github.com/emiago/sipgo v1.7.5 // indirect
	github.com/gobwas/httphead v0.1.0 // indirect
	github.com/gobwas/pool v0.2.1 // indirect
	github.com/gobwas/ws v1.3.2 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/icholy/digest v1.2.0 // indirect
	github.com/kr/text v0.2.0 // indirect
	github.com/pion/datachannel v1.6.4 // indirect
	github.com/pion/dtls/v3 v3.1.16 // indirect
	github.com/pion/ice/v4 v4.4.10 // indirect
	github.com/pion/interceptor v0.1.53 // indirect
	github.com/pion/logging v0.2.4 // indirect
	github.com/pion/mdns/v2 v2.2.2 // indirect
	github.com/pion/randutil v0.1.0 // indirect
	github.com/pion/rtcp v1.2.21 // indirect
	github.com/pion/rtp v1.10.6 // indirect
	github.com/pion/sctp v1.12.3 // indirect
	github.com/pion/sdp/v3 v3.0.20 // indirect
	github.com/pion/srtp/v3 v3.1.3 // indirect
	github.com/pion/stun/v4 v4.0.1 // indirect
	github.com/pion/transport/v5 v5.1.7 // indirect
	github.com/pion/turn/v5 v5.1.4 // indirect
	github.com/pion/webrtc/v4 v4.2.30 // indirect
	github.com/tetratelabs/wazero v1.12.0 // indirect
	github.com/wlynxg/anet v0.0.5 // indirect
	go.opentelemetry.io/otel v1.48.0 // indirect
	go.opentelemetry.io/otel/metric v1.48.0 // indirect
	go.opentelemetry.io/otel/trace v1.48.0 // indirect
	golang.org/x/crypto v0.58.0 // indirect
	golang.org/x/net v0.62.0 // indirect
	golang.org/x/sync v0.25.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/time v0.16.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
)

replace (
	github.com/greatacademy/pipego => ..
	github.com/greatacademy/pipego/bus/nats => ../bus/nats
	github.com/greatacademy/pipego/bus/valkey => ../bus/valkey
	github.com/greatacademy/pipego/client => ../client
	github.com/greatacademy/pipego/dsp => ../dsp
	github.com/greatacademy/pipego/harness/pi/durable => ../harness/pi/durable
	github.com/greatacademy/pipego/harness/pi/embed => ../harness/pi/embed
	github.com/greatacademy/pipego/smartturn => ../smartturn
	github.com/greatacademy/pipego/text => ../text
	github.com/greatacademy/pipego/transports/livekit => ../transports/livekit
	github.com/greatacademy/pipego/transports/sip => ../transports/sip
	github.com/greatacademy/pipego/transports/webrtc => ../transports/webrtc
	github.com/greatacademy/pipego/transports/whatsapp => ../transports/whatsapp
)

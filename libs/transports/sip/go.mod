module github.com/greatacademy/pipego/libs/transports/sip

go 1.27.2

require (
	github.com/emiago/sipgo v0.33.0
	github.com/greatacademy/pipego/libs/audio v0.0.0
	github.com/greatacademy/pipego/libs/frames v0.0.0
	github.com/greatacademy/pipego/libs/pipeline v0.0.0
	github.com/pion/rtp v1.8.23
)

require (
	github.com/gobwas/httphead v0.1.0 // indirect
	github.com/gobwas/pool v0.2.1 // indirect
	github.com/gobwas/ws v1.3.2 // indirect
	github.com/google/go-cmp v0.7.0 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/icholy/digest v1.1.0 // indirect
	github.com/pion/randutil v0.1.0 // indirect
	golang.org/x/sys v0.44.0 // indirect
)

replace (
	github.com/greatacademy/pipego/libs/audio => ../../audio
	github.com/greatacademy/pipego/libs/frames => ../../frames
	github.com/greatacademy/pipego/libs/pipeline => ../../pipeline
)

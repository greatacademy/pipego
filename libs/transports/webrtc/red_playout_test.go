package webrtc_test

import (
	"bytes"
	"testing"

	"github.com/greatacademy/pipego/libs/transports/webrtc"
)

func TestOpusREDRoundTripAndPlayoutDelay(t *testing.T) {
	red, err := webrtc.EncodeRED(
		[]webrtc.REDBlock{
			{PayloadType: 111, TimestampOffset: 1920, Data: []byte{1, 2, 3}},
			{PayloadType: 111, TimestampOffset: 960, Data: []byte{4, 5, 6, 7}},
		},
		webrtc.REDBlock{PayloadType: 111, Data: []byte{8, 9}},
	)
	if err != nil {
		t.Fatalf("EncodeRED: %v", err)
	}
	gotRed, gotPrim, err := webrtc.DecodeRED(red)
	if err != nil {
		t.Fatalf("DecodeRED: %v", err)
	}
	if len(gotRed) != 2 || gotRed[0].TimestampOffset != 1920 || !bytes.Equal(gotRed[1].Data, []byte{4, 5, 6, 7}) {
		t.Fatalf("unexpected redundant blocks: %+v", gotRed)
	}
	if gotPrim.PayloadType != 111 || !bytes.Equal(gotPrim.Data, []byte{8, 9}) {
		t.Fatalf("unexpected primary block: %+v", gotPrim)
	}

	ext, err := webrtc.EncodePlayoutDelay(webrtc.PlayoutDelay{MinMs: 40, MaxMs: 250})
	if err != nil {
		t.Fatalf("EncodePlayoutDelay: %v", err)
	}
	dec, err := webrtc.DecodePlayoutDelay(ext)
	if err != nil {
		t.Fatalf("DecodePlayoutDelay: %v", err)
	}
	if dec.MinMs != 40 || dec.MaxMs != 250 {
		t.Fatalf("decoded playout delay = %+v, want {40 250}", dec)
	}
}

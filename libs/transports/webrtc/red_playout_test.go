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

// Ported edge cases from livekit pkg/sfu/redreceiver_test.go and playoutdelay_test.go.
func TestOpusREDAndPlayoutDelayEdgeCases(t *testing.T) {
	t.Run("RED primary-only and max 14-bit offset + 10-bit block length", func(t *testing.T) {
		primOnly, err := webrtc.EncodeRED(nil, webrtc.REDBlock{PayloadType: 111, Data: []byte("opus")})
		if err != nil {
			t.Fatalf("EncodeRED primary-only: %v", err)
		}
		reds, prim, err := webrtc.DecodeRED(primOnly)
		if err != nil || len(reds) != 0 || string(prim.Data) != "opus" {
			t.Fatalf("DecodeRED primary-only: reds=%d prim=%+v err=%v", len(reds), prim, err)
		}

		maxBlock := bytes.Repeat([]byte{0xAB}, 0x3FF) // 1023 bytes = max 10-bit RED block length
		pkt, err := webrtc.EncodeRED(
			[]webrtc.REDBlock{{PayloadType: 127, TimestampOffset: 0x3FFF, Data: maxBlock}},
			webrtc.REDBlock{PayloadType: 127, Data: []byte{0xCD}},
		)
		if err != nil {
			t.Fatalf("EncodeRED max bounds: %v", err)
		}
		reds, prim, err = webrtc.DecodeRED(pkt)
		if err != nil || len(reds) != 1 || reds[0].TimestampOffset != 0x3FFF || len(reds[0].Data) != 0x3FF || prim.PayloadType != 127 {
			t.Fatalf("DecodeRED max bounds mismatch: reds=%+v prim=%+v err=%v", reds, prim, err)
		}
	})

	t.Run("RED validation rejects out-of-range fields and truncated inputs", func(t *testing.T) {
		if _, err := webrtc.EncodeRED([]webrtc.REDBlock{{PayloadType: 128}}, webrtc.REDBlock{PayloadType: 111}); err == nil {
			t.Fatalf("expected error for redundant PayloadType > 127")
		}
		if _, err := webrtc.EncodeRED(nil, webrtc.REDBlock{PayloadType: 128}); err == nil {
			t.Fatalf("expected error for primary PayloadType > 127")
		}
		if _, err := webrtc.EncodeRED([]webrtc.REDBlock{{PayloadType: 111, TimestampOffset: 0x4000}}, webrtc.REDBlock{PayloadType: 111}); err == nil {
			t.Fatalf("expected error for TimestampOffset > 14-bit")
		}
		if _, err := webrtc.EncodeRED([]webrtc.REDBlock{{PayloadType: 111, Data: make([]byte, 1024)}}, webrtc.REDBlock{PayloadType: 111}); err == nil {
			t.Fatalf("expected error for redundant block length > 1023")
		}

		for name, bad := range map[string][]byte{
			"empty":               nil,
			"truncated-red-hdr":   {0x80 | 111, 0x01},
			"missing-primary-hdr": {0x80 | 111, 0x00, 0x00, 0x02},
			"truncated-red-body":  {0x80 | 111, 0x00, 0x00, 0x05, 111, 0x01, 0x02},
		} {
			if _, _, err := webrtc.DecodeRED(bad); err == nil {
				t.Fatalf("DecodeRED(%s) unexpectedly succeeded", name)
			}
		}
	})

	t.Run("PlayoutDelay min/max boundaries, quantization, and error paths", func(t *testing.T) {
		for _, tc := range []struct {
			in      webrtc.PlayoutDelay
			wantMin uint16
			wantMax uint16
		}{
			{webrtc.PlayoutDelay{MinMs: 0, MaxMs: 0}, 0, 0},
			{webrtc.PlayoutDelay{MinMs: 40950, MaxMs: 40950}, 40950, 40950},
			{webrtc.PlayoutDelay{MinMs: 15, MaxMs: 259}, 10, 250}, // quantized down to 10ms steps
		} {
			raw, err := webrtc.EncodePlayoutDelay(tc.in)
			if err != nil {
				t.Fatalf("EncodePlayoutDelay(%+v): %v", tc.in, err)
			}
			got, err := webrtc.DecodePlayoutDelay(raw)
			if err != nil || got.MinMs != tc.wantMin || got.MaxMs != tc.wantMax {
				t.Fatalf("PlayoutDelay(%+v) -> %+v (err=%v), want {%d %d}", tc.in, got, err, tc.wantMin, tc.wantMax)
			}
		}

		if _, err := webrtc.EncodePlayoutDelay(webrtc.PlayoutDelay{MinMs: 300, MaxMs: 100}); err == nil {
			t.Fatalf("expected error for MinMs > MaxMs")
		}
		if _, err := webrtc.EncodePlayoutDelay(webrtc.PlayoutDelay{MinMs: 0, MaxMs: 40960}); err == nil {
			t.Fatalf("expected error for MaxMs exceeding 12-bit 10ms limit (40950ms)")
		}
		if _, err := webrtc.DecodePlayoutDelay([]byte{0x00, 0x01}); err == nil {
			t.Fatalf("expected error for playout-delay shorter than 3 bytes")
		}
	})
}

package webrtc

import (
	"errors"
	"fmt"
)

// PlayoutDelayURI is the WebRTC RTP header extension URI for playout delay bounds.
const PlayoutDelayURI = "http://www.webrtc.org/experiments/rtp-hdrext/playout-delay"

// REDBlock represents a single audio block inside an RFC 2198 redundant audio packet.
// Historical redundant blocks carry a non-zero TimestampOffset; the primary block
// has TimestampOffset == 0.
type REDBlock struct {
	PayloadType     uint8
	TimestampOffset uint16 // 14-bit offset relative to primary RTP timestamp
	Data            []byte
}

// EncodeRED encodes redundant historical blocks followed by the primary block
// into an RFC 2198 RED RTP payload (used for Opus packet-loss recovery).
func EncodeRED(redundant []REDBlock, primary REDBlock) ([]byte, error) {
	total := 1 + len(primary.Data)
	for _, blk := range redundant {
		if blk.PayloadType > 0x7F {
			return nil, fmt.Errorf("invalid RED payload type %d", blk.PayloadType)
		}
		if blk.TimestampOffset > 0x3FFF {
			return nil, fmt.Errorf("RED timestamp offset %d exceeds 14-bit limit", blk.TimestampOffset)
		}
		if len(blk.Data) > 0x3FF {
			return nil, fmt.Errorf("RED block length %d exceeds 10-bit limit", len(blk.Data))
		}
		total += 4 + len(blk.Data)
	}
	if primary.PayloadType > 0x7F {
		return nil, fmt.Errorf("invalid primary RED payload type %d", primary.PayloadType)
	}

	out := make([]byte, 0, total)
	for _, blk := range redundant {
		blen := uint16(len(blk.Data))
		out = append(out,
			0x80|(blk.PayloadType&0x7F),
			byte(blk.TimestampOffset>>6),
			byte((blk.TimestampOffset&0x3F)<<2)|byte((blen>>8)&0x03),
			byte(blen&0xFF),
		)
	}
	out = append(out, primary.PayloadType&0x7F)
	for _, blk := range redundant {
		out = append(out, blk.Data...)
	}
	out = append(out, primary.Data...)
	return out, nil
}

// DecodeRED parses an RFC 2198 RED payload into its redundant historical blocks
// and the trailing primary block.
func DecodeRED(payload []byte) ([]REDBlock, REDBlock, error) {
	if len(payload) == 0 {
		return nil, REDBlock{}, errors.New("empty RED payload")
	}
	type hdr struct {
		pt     uint8
		offset uint16
		length int
	}
	var hdrs []hdr
	pos := 0
	var primaryPT uint8
	for {
		if pos >= len(payload) {
			return nil, REDBlock{}, errors.New("truncated RED header")
		}
		b0 := payload[pos]
		if b0&0x80 == 0 {
			primaryPT = b0 & 0x7F
			pos++
			break
		}
		if pos+4 > len(payload) {
			return nil, REDBlock{}, errors.New("truncated RED redundant header")
		}
		tsOffset := (uint16(payload[pos+1]) << 6) | (uint16(payload[pos+2]) >> 2)
		blen := (int(payload[pos+2]&0x03) << 8) | int(payload[pos+3])
		hdrs = append(hdrs, hdr{pt: b0 & 0x7F, offset: tsOffset, length: blen})
		pos += 4
	}

	redundant := make([]REDBlock, 0, len(hdrs))
	for _, h := range hdrs {
		if pos+h.length > len(payload) {
			return nil, REDBlock{}, errors.New("truncated RED redundant data")
		}
		cp := make([]byte, h.length)
		copy(cp, payload[pos:pos+h.length])
		redundant = append(redundant, REDBlock{
			PayloadType:     h.pt,
			TimestampOffset: h.offset,
			Data:            cp,
		})
		pos += h.length
	}

	primaryData := make([]byte, len(payload)-pos)
	copy(primaryData, payload[pos:])
	return redundant, REDBlock{PayloadType: primaryPT, Data: primaryData}, nil
}

// PlayoutDelay represents the 3-byte WebRTC playout-delay RTP header extension
// (12-bit MinMs and 12-bit MaxMs quantized in 10ms units, matching LiveKit's pkg/sfu/playoutdelay.go).
type PlayoutDelay struct {
	MinMs uint16
	MaxMs uint16
}

// EncodePlayoutDelay encodes MinMs and MaxMs into the 3-byte RTP extension payload.
func EncodePlayoutDelay(d PlayoutDelay) ([]byte, error) {
	minUnits := d.MinMs / 10
	maxUnits := d.MaxMs / 10
	if minUnits > 0x0FFF || maxUnits > 0x0FFF {
		return nil, fmt.Errorf("playout delay exceeds 12-bit 10ms unit limit: %+v", d)
	}
	if minUnits > maxUnits {
		return nil, fmt.Errorf("playout delay min (%d) > max (%d)", d.MinMs, d.MaxMs)
	}
	return []byte{
		byte(minUnits >> 4),
		byte((minUnits&0x0F)<<4) | byte((maxUnits>>8)&0x0F),
		byte(maxUnits & 0xFF),
	}, nil
}

// DecodePlayoutDelay decodes a 3-byte WebRTC playout-delay RTP header extension payload.
func DecodePlayoutDelay(b []byte) (PlayoutDelay, error) {
	if len(b) < 3 {
		return PlayoutDelay{}, errors.New("playout-delay extension shorter than 3 bytes")
	}
	minUnits := (uint16(b[0]) << 4) | (uint16(b[1]) >> 4)
	maxUnits := (uint16(b[1]&0x0F) << 8) | uint16(b[2])
	return PlayoutDelay{
		MinMs: minUnits * 10,
		MaxMs: maxUnits * 10,
	}, nil
}

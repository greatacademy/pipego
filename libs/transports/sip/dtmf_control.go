package sip

import (
	"errors"
	"fmt"
	"strings"
)

// RFC2833PayloadType is the standard dynamic RTP payload type for telephone-event DTMF.
const RFC2833PayloadType uint8 = 101

// RFC2833Event represents a decoded RFC 2833/4733 DTMF telephone-event RTP payload.
type RFC2833Event struct {
	Digit    string
	End      bool
	Volume   uint8
	Duration uint16
}

var dtmfCodeToDigit = map[uint8]string{
	0: "0", 1: "1", 2: "2", 3: "3", 4: "4", 5: "5", 6: "6", 7: "7", 8: "8", 9: "9",
	10: "*", 11: "#", 12: "A", 13: "B", 14: "C", 15: "D",
}

var digitToDTMFCode = map[string]uint8{
	"0": 0, "1": 1, "2": 2, "3": 3, "4": 4, "5": 5, "6": 6, "7": 7, "8": 8, "9": 9,
	"*": 10, "#": 11, "A": 12, "B": 13, "C": 14, "D": 15,
}

// EncodeRFC2833DTMF encodes a DTMF event into the 4-byte RFC 2833/4733 RTP payload.
func EncodeRFC2833DTMF(ev RFC2833Event) ([]byte, error) {
	code, ok := digitToDTMFCode[strings.ToUpper(ev.Digit)]
	if !ok {
		return nil, fmt.Errorf("unsupported RFC2833 DTMF digit %q", ev.Digit)
	}
	b1 := ev.Volume & 0x3F
	if ev.End {
		b1 |= 0x80
	}
	return []byte{
		code,
		b1,
		byte(ev.Duration >> 8),
		byte(ev.Duration & 0xFF),
	}, nil
}

// DecodeRFC2833DTMF parses a 4-byte RFC 2833/4733 telephone-event RTP payload.
func DecodeRFC2833DTMF(payload []byte) (RFC2833Event, error) {
	if len(payload) < 4 {
		return RFC2833Event{}, errors.New("RFC2833 payload shorter than 4 bytes")
	}
	digit, ok := dtmfCodeToDigit[payload[0]]
	if !ok {
		return RFC2833Event{}, fmt.Errorf("unknown RFC2833 event code %d", payload[0])
	}
	return RFC2833Event{
		Digit:    digit,
		End:      payload[1]&0x80 != 0,
		Volume:   payload[1] & 0x3F,
		Duration: uint16(payload[2])<<8 | uint16(payload[3]),
	}, nil
}

// BuildHoldSDP returns an SDP body with `a=sendonly` to place a SIP call on hold.
func BuildHoldSDP(localIP string, rtpPort int) string {
	return strings.Replace(BuildPCMUSDPAnswer(localIP, rtpPort), "a=sendrecv", "a=sendonly", 1)
}

// BuildResumeSDP returns an SDP body with `a=sendrecv` to resume a held SIP call.
func BuildResumeSDP(localIP string, rtpPort int) string {
	return BuildPCMUSDPAnswer(localIP, rtpPort)
}

// BuildReferHeaders builds the Refer-To and Referred-By headers for a SIP blind transfer.
func BuildReferHeaders(targetURI, referredByURI string) map[string]string {
	h := map[string]string{
		"Refer-To": fmt.Sprintf("<%s>", targetURI),
	}
	if referredByURI != "" {
		h["Referred-By"] = fmt.Sprintf("<%s>", referredByURI)
	}
	return h
}

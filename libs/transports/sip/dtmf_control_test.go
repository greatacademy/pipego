package sip_test

import (
	"strings"
	"testing"

	"github.com/greatacademy/pipego/libs/transports/sip"
)

func TestSIPRFC2833DTMFAndCallControl(t *testing.T) {
	raw, err := sip.EncodeRFC2833DTMF(sip.RFC2833Event{
		Digit:    "#",
		End:      true,
		Volume:   10,
		Duration: 1600,
	})
	if err != nil {
		t.Fatalf("EncodeRFC2833DTMF: %v", err)
	}
	dec, err := sip.DecodeRFC2833DTMF(raw)
	if err != nil {
		t.Fatalf("DecodeRFC2833DTMF: %v", err)
	}
	if dec.Digit != "#" || !dec.End || dec.Volume != 10 || dec.Duration != 1600 {
		t.Fatalf("unexpected decoded RFC2833: %+v", dec)
	}

	hold := sip.BuildHoldSDP("127.0.0.1", 10000)
	if !strings.Contains(hold, "a=sendonly") {
		t.Fatalf("expected sendonly in hold SDP: %s", hold)
	}
	resume := sip.BuildResumeSDP("127.0.0.1", 10000)
	if !strings.Contains(resume, "a=sendrecv") {
		t.Fatalf("expected sendrecv in resume SDP: %s", resume)
	}
	hdrs := sip.BuildReferHeaders("sip:agent@example.com", "sip:bot@example.com")
	if hdrs["Refer-To"] != "<sip:agent@example.com>" || hdrs["Referred-By"] != "<sip:bot@example.com>" {
		t.Fatalf("unexpected REFER headers: %+v", hdrs)
	}
}

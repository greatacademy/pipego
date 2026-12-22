package sip_test

import (
	"bytes"
	"strings"
	"testing"

	"github.com/pion/rtp"

	siptransport "github.com/greatacademy/pipego/libs/transports/sip"
)

func TestSRTPSDESKeyExchangeAndPacketEncryption(t *testing.T) {
	kmA, err := siptransport.GenerateSRTPKeyMaterial()
	if err != nil {
		t.Fatalf("GenerateSRTPKeyMaterial A: %v", err)
	}
	kmB, err := siptransport.GenerateSRTPKeyMaterial()
	if err != nil {
		t.Fatalf("GenerateSRTPKeyMaterial B: %v", err)
	}

	attrA, err := kmA.FormatSDPCryptoAttr(1)
	if err != nil {
		t.Fatalf("FormatSDPCryptoAttr: %v", err)
	}
	sdp := siptransport.BuildSDPOfferOrAnswer("127.0.0.1", 5004, nil, attrA)
	if !strings.Contains(sdp, "RTP/SAVP") {
		t.Fatalf("expected RTP/SAVP in SRTP SDP:\n%s", sdp)
	}

	tag, parsedA, err := siptransport.ParseSDPCryptoAttr(sdp)
	if err != nil {
		t.Fatalf("ParseSDPCryptoAttr: %v", err)
	}
	if tag != 1 || !bytes.Equal(parsedA.MasterKey, kmA.MasterKey) || !bytes.Equal(parsedA.MasterSalt, kmA.MasterSalt) {
		t.Fatal("parsed SDES key material mismatch")
	}

	sessA, err := siptransport.NewSRTPSession(kmA, kmB)
	if err != nil {
		t.Fatalf("NewSRTPSession A: %v", err)
	}
	sessB, err := siptransport.NewSRTPSession(kmB, kmA)
	if err != nil {
		t.Fatalf("NewSRTPSession B: %v", err)
	}

	orig := rtp.Packet{
		Header: rtp.Header{
			Version:        2,
			PayloadType:    0,
			SequenceNumber: 42,
			Timestamp:      320,
			SSRC:           0x12345678,
		},
		Payload: []byte("secret-voice-payload"),
	}
	rawPlain, err := orig.Marshal()
	if err != nil {
		t.Fatalf("Marshal RTP: %v", err)
	}
	encrypted, err := sessA.EncryptRTP(rawPlain)
	if err != nil {
		t.Fatalf("EncryptRTP: %v", err)
	}
	if bytes.Contains(encrypted, orig.Payload) {
		t.Fatal("SRTP ciphertext still contains plaintext payload")
	}

	var hdr rtp.Header
	decrypted, err := sessB.DecryptRTP(encrypted, &hdr)
	if err != nil {
		t.Fatalf("DecryptRTP: %v", err)
	}
	var outPkt rtp.Packet
	if err := outPkt.Unmarshal(decrypted); err != nil {
		t.Fatalf("Unmarshal decrypted RTP: %v", err)
	}
	if !bytes.Equal(outPkt.Payload, orig.Payload) || outPkt.SequenceNumber != 42 {
		t.Fatalf("decrypted packet mismatch: got %q seq=%d", outPkt.Payload, outPkt.SequenceNumber)
	}
}

func TestSIPDigestAuthenticationAndG722Negotiation(t *testing.T) {
	hdr := `Digest realm="sip.example.com", nonce="dcd98b7102dd2f0e8b11d0f600bfb0c093", qop="auth", opaque="5ccc069c403ebaf9f0171e9517f40e41"`
	ch, err := siptransport.ParseDigestChallenge(hdr)
	if err != nil {
		t.Fatalf("ParseDigestChallenge: %v", err)
	}
	auth := siptransport.BuildDigestAuthHeader("REGISTER", "sip:sip.example.com", "alice", "secret", ch, "00000001", "0a4f113b")
	if !strings.Contains(auth, `username="alice"`) || !strings.Contains(auth, `qop=auth`) || !strings.Contains(auth, `response="`) {
		t.Fatalf("unexpected Digest Authorization header: %s", auth)
	}

	offerSDP := "v=0\r\nc=IN IP4 10.0.0.2\r\nm=audio 16000 RTP/AVP 9 8 0 101\r\n"
	codec := siptransport.NegotiateSDPCodec(offerSDP)
	if codec.Name() != "G722" || codec.SampleRate() != 16000 {
		t.Fatalf("expected wideband G722 negotiation, got %s (%dHz)", codec.Name(), codec.SampleRate())
	}
}

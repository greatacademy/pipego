package sip

import (
	"crypto/md5"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/pion/rtp"
	"github.com/pion/srtp/v3"
)

const (
	// SRTPProfileAES128CMHMACSHA180 is the RFC 4568 SDES suite name for AES_CM_128_HMAC_SHA1_80.
	SRTPProfileAES128CMHMACSHA180 = "AES_CM_128_HMAC_SHA1_80"
	sdesMasterKeyLen              = 16
	sdesMasterSaltLen             = 14
)

// SRTPKeyMaterial holds a 16-byte AES-128 master key and 14-byte SRTP master salt (RFC 3711 / RFC 4568).
type SRTPKeyMaterial struct {
	MasterKey  []byte
	MasterSalt []byte
}

// GenerateSRTPKeyMaterial generates cryptographically random SDES key material (16B key + 14B salt).
func GenerateSRTPKeyMaterial() (SRTPKeyMaterial, error) {
	raw := make([]byte, sdesMasterKeyLen+sdesMasterSaltLen)
	if _, err := rand.Read(raw); err != nil {
		return SRTPKeyMaterial{}, fmt.Errorf("generate srtp key: %w", err)
	}
	return SRTPKeyMaterial{
		MasterKey:  raw[:sdesMasterKeyLen],
		MasterSalt: raw[sdesMasterKeyLen:],
	}, nil
}

// FormatSDESInline encodes key and salt into the RFC 4568 base64 `inline:` string (40 chars).
func (km SRTPKeyMaterial) FormatSDESInline() (string, error) {
	if len(km.MasterKey) != sdesMasterKeyLen || len(km.MasterSalt) != sdesMasterSaltLen {
		return "", errors.New("SRTP AES_CM_128_HMAC_SHA1_80 requires 16-byte key and 14-byte salt")
	}
	combined := make([]byte, sdesMasterKeyLen+sdesMasterSaltLen)
	copy(combined[:sdesMasterKeyLen], km.MasterKey)
	copy(combined[sdesMasterKeyLen:], km.MasterSalt)
	return base64.StdEncoding.EncodeToString(combined), nil
}

// FormatSDPCryptoAttr builds an `a=crypto:<tag> AES_CM_128_HMAC_SHA1_80 inline:<b64>` SDP attribute line.
func (km SRTPKeyMaterial) FormatSDPCryptoAttr(tag int) (string, error) {
	if tag <= 0 {
		tag = 1
	}
	inline, err := km.FormatSDESInline()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("a=crypto:%d %s inline:%s", tag, SRTPProfileAES128CMHMACSHA180, inline), nil
}

// ParseSDPCryptoAttr extracts the first AES_CM_128_HMAC_SHA1_80 SDES key material from an SDP body.
func ParseSDPCryptoAttr(sdpBody string) (tag int, km SRTPKeyMaterial, err error) {
	for line := range strings.SplitSeq(sdpBody, "\n") {
		line = strings.TrimSpace(line)
		after, ok := strings.CutPrefix(line, "a=crypto:")
		if !ok {
			continue
		}
		fields := strings.Fields(after)
		if len(fields) < 3 {
			continue
		}
		if !strings.EqualFold(fields[1], SRTPProfileAES128CMHMACSHA180) {
			continue
		}
		keyParam := fields[2]
		if semi := strings.IndexByte(keyParam, ';'); semi >= 0 {
			keyParam = keyParam[:semi]
		}
		if slash := strings.IndexByte(keyParam, '|'); slash >= 0 {
			keyParam = keyParam[:slash]
		}
		b64, ok := strings.CutPrefix(keyParam, "inline:")
		if !ok {
			continue
		}
		raw, decErr := base64.StdEncoding.DecodeString(b64)
		if decErr != nil || len(raw) < sdesMasterKeyLen+sdesMasterSaltLen {
			return 0, SRTPKeyMaterial{}, errors.New("invalid base64 SDES inline key material")
		}
		var parsedTag int
		_, _ = fmt.Sscanf(fields[0], "%d", &parsedTag)
		if parsedTag <= 0 {
			parsedTag = 1
		}
		return parsedTag, SRTPKeyMaterial{
			MasterKey:  append([]byte(nil), raw[:sdesMasterKeyLen]...),
			MasterSalt: append([]byte(nil), raw[sdesMasterKeyLen:sdesMasterKeyLen+sdesMasterSaltLen]...),
		}, nil
	}
	return 0, SRTPKeyMaterial{}, errors.New("SDP contains no AES_CM_128_HMAC_SHA1_80 a=crypto line")
}

// SRTPSession encrypts outbound RTP packets and decrypts inbound SRTP packets using pion/srtp/v3.
type SRTPSession struct {
	encMu sync.Mutex
	decMu sync.Mutex
	enc   *srtp.Context
	dec   *srtp.Context
}

// NewSRTPSession creates a bidirectional SRTP session from local (encrypt) and remote (decrypt) keys.
func NewSRTPSession(local, remote SRTPKeyMaterial) (*SRTPSession, error) {
	enc, err := srtp.CreateContext(local.MasterKey, local.MasterSalt, srtp.ProtectionProfileAes128CmHmacSha1_80)
	if err != nil {
		return nil, fmt.Errorf("create local srtp context: %w", err)
	}
	dec, err := srtp.CreateContext(remote.MasterKey, remote.MasterSalt, srtp.ProtectionProfileAes128CmHmacSha1_80)
	if err != nil {
		return nil, fmt.Errorf("create remote srtp context: %w", err)
	}
	return &SRTPSession{enc: enc, dec: dec}, nil
}

// EncryptRTP encrypts a raw marshaled RTP packet into an SRTP packet.
func (s *SRTPSession) EncryptRTP(plaintextRTP []byte) ([]byte, error) {
	s.encMu.Lock()
	defer s.encMu.Unlock()
	return s.enc.EncryptRTP(nil, plaintextRTP, nil)
}

// DecryptRTP verifies and decrypts an inbound SRTP packet into a plaintext RTP packet.
func (s *SRTPSession) DecryptRTP(ciphertext []byte, headerOut *rtp.Header) ([]byte, error) {
	s.decMu.Lock()
	defer s.decMu.Unlock()
	return s.dec.DecryptRTP(nil, ciphertext, headerOut)
}

// DigestChallenge represents a parsed SIP 401/407 WWW-Authenticate or Proxy-Authenticate header.
type DigestChallenge struct {
	Realm     string
	Nonce     string
	Qop       string
	Opaque    string
	Algorithm string
}

// ParseDigestChallenge parses a SIP Digest challenge header value (e.g. `Digest realm="...", nonce="..."`).
func ParseDigestChallenge(headerVal string) (DigestChallenge, error) {
	trimmed := strings.TrimSpace(headerVal)
	if len(trimmed) < 6 || !strings.EqualFold(trimmed[:6], "digest") {
		return DigestChallenge{}, errors.New("not a Digest challenge")
	}
	rest := strings.TrimSpace(trimmed[6:])
	var ch DigestChallenge
	for part := range strings.SplitSeq(rest, ",") {
		part = strings.TrimSpace(part)
		eq := strings.IndexByte(part, '=')
		if eq <= 0 {
			continue
		}
		k := strings.ToLower(strings.TrimSpace(part[:eq]))
		v := strings.Trim(strings.TrimSpace(part[eq+1:]), `"`)
		switch k {
		case "realm":
			ch.Realm = v
		case "nonce":
			ch.Nonce = v
		case "qop":
			ch.Qop = v
		case "opaque":
			ch.Opaque = v
		case "algorithm":
			ch.Algorithm = v
		}
	}
	if ch.Realm == "" || ch.Nonce == "" {
		return DigestChallenge{}, errors.New("digest challenge missing realm or nonce")
	}
	return ch, nil
}

// BuildDigestAuthHeader computes an RFC 2617 / RFC 3261 SIP Digest Authorization header value.
func BuildDigestAuthHeader(method, uri, username, password string, ch DigestChallenge, nc, cnonce string) string {
	ha1 := md5Hex(fmt.Sprintf("%s:%s:%s", username, ch.Realm, password))
	ha2 := md5Hex(fmt.Sprintf("%s:%s", strings.ToUpper(method), uri))

	useAuthQop := false
	for q := range strings.SplitSeq(ch.Qop, ",") {
		if strings.EqualFold(strings.TrimSpace(q), "auth") {
			useAuthQop = true
			break
		}
	}
	if useAuthQop {
		if nc == "" {
			nc = "00000001"
		}
		if cnonce == "" {
			var b [8]byte
			_, _ = rand.Read(b[:])
			cnonce = hex.EncodeToString(b[:])
		}
	}

	var resp string
	if useAuthQop {
		resp = md5Hex(fmt.Sprintf("%s:%s:%s:%s:auth:%s", ha1, ch.Nonce, nc, cnonce, ha2))
	} else {
		resp = md5Hex(fmt.Sprintf("%s:%s:%s", ha1, ch.Nonce, ha2))
	}

	var parts []string
	parts = append(parts,
		fmt.Sprintf(`username="%s"`, username),
		fmt.Sprintf(`realm="%s"`, ch.Realm),
		fmt.Sprintf(`nonce="%s"`, ch.Nonce),
		fmt.Sprintf(`uri="%s"`, uri),
		fmt.Sprintf(`response="%s"`, resp),
		"algorithm=MD5",
	)
	if useAuthQop {
		parts = append(parts, "qop=auth", fmt.Sprintf("nc=%s", nc), fmt.Sprintf(`cnonce="%s"`, cnonce))
	}
	if ch.Opaque != "" {
		parts = append(parts, fmt.Sprintf(`opaque="%s"`, ch.Opaque))
	}
	return "Digest " + strings.Join(parts, ", ")
}

func md5Hex(s string) string {
	sum := md5.Sum([]byte(s))
	return hex.EncodeToString(sum[:])
}

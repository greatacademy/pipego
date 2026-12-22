package sip

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/emiago/sipgo"
	"github.com/emiago/sipgo/sip"
	"github.com/pion/rtp"

	"github.com/greatacademy/pipego/libs/audio"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

const (
	pcmuPayloadType = 0
	pcmaPayloadType = 8
	g722PayloadType = 9
)

// Config configures a SIP/RTP/SRTP Transport.
type Config struct {
	UserAgent       string
	LocalIP         string
	InputSampleRate int
	Resampler       audio.Resampler
	Codec           audio.AudioCodec // Optional preferred codec (G722, PCMA, PCMU, Opus); defaults to PCMU for SDP compatibility with auto-negotiation
	EnableSRTP      bool
	ChunkDuration   time.Duration
	Username        string
	Password        string
}

// ParseSDPRTPAddr extracts the remote RTP IP:port from an SDP offer/answer body.
func ParseSDPRTPAddr(sdpBody string) (string, error) {
	var ip string
	var port int
	for line := range strings.SplitSeq(sdpBody, "\n") {
		line = strings.TrimSpace(line)
		if after, ok := strings.CutPrefix(line, "c=IN IP4 "); ok {
			ip = strings.TrimSpace(after)
		}
		if after, ok := strings.CutPrefix(line, "m=audio "); ok {
			fields := strings.Fields(after)
			if len(fields) > 0 {
				p, err := strconv.Atoi(fields[0])
				if err == nil {
					port = p
				}
			}
		}
	}
	if ip == "" || port <= 0 {
		return "", errors.New("SDP missing c=IN IP4 or m=audio port")
	}
	return net.JoinHostPort(ip, strconv.Itoa(port)), nil
}

// NegotiateSDPCodec inspects offered payload types in an SDP body and selects the
// highest-fidelity mutually supported codec (G.722 wideband -> PCMA -> PCMU).
func NegotiateSDPCodec(sdpBody string) audio.AudioCodec {
	for line := range strings.SplitSeq(sdpBody, "\n") {
		line = strings.TrimSpace(line)
		after, ok := strings.CutPrefix(line, "m=audio ")
		if !ok {
			continue
		}
		fields := strings.Fields(after)
		if len(fields) < 3 {
			continue
		}
		pts := fields[2:]
		for _, pt := range pts {
			switch pt {
			case "9":
				return audio.NewG722Codec()
			case "8":
				return audio.PCMACodec{}
			case "0":
				return audio.PCMUCodec{}
			}
		}
	}
	return audio.PCMUCodec{}
}

// BuildSDPOfferOrAnswer builds an SDP body advertising codec, RFC 2833 telephone-event,
// and optional SDES SRTP (`RTP/SAVP` + `a=crypto`).
func BuildSDPOfferOrAnswer(localIP string, rtpPort int, codec audio.AudioCodec, srtpAttr string) string {
	if codec == nil {
		codec = audio.PCMUCodec{}
	}
	proto := "RTP/AVP"
	if srtpAttr != "" {
		proto = "RTP/SAVP"
	}
	lines := []string{
		"v=0",
		fmt.Sprintf("o=pipego 0 0 IN IP4 %s", localIP),
		"s=PipeGo",
		fmt.Sprintf("c=IN IP4 %s", localIP),
		"t=0 0",
		fmt.Sprintf("m=audio %d %s %d %d", rtpPort, proto, codec.PayloadType(), RFC2833PayloadType),
		fmt.Sprintf("a=rtpmap:%d %s/%d", codec.PayloadType(), codec.Name(), codec.RTPClockRate()),
		fmt.Sprintf("a=rtpmap:%d telephone-event/8000", RFC2833PayloadType),
		"a=fmtp:101 0-15",
	}
	if srtpAttr != "" {
		lines = append(lines, srtpAttr)
	}
	lines = append(lines, "a=sendrecv", "")
	return strings.Join(lines, "\r\n")
}

// BuildPCMUSDPAnswer builds a minimal G.711 PCMU (8kHz) SDP answer advertising localIP:rtpPort.
func BuildPCMUSDPAnswer(localIP string, rtpPort int) string {
	return strings.Join([]string{
		"v=0",
		fmt.Sprintf("o=pipego 0 0 IN IP4 %s", localIP),
		"s=PipeGo",
		fmt.Sprintf("c=IN IP4 %s", localIP),
		"t=0 0",
		fmt.Sprintf("m=audio %d RTP/AVP 0", rtpPort),
		"a=rtpmap:0 PCMU/8000",
		"a=sendrecv",
		"",
	}, "\r\n")
}

// Transport bridges a SIP dialog + UDP RTP/SRTP stream (G.722, PCMA, PCMU, RFC 2833 DTMF)
// to PipeGo Input and paced BaseOutputTransport processors.
type Transport struct {
	cfg Config

	mu          sync.Mutex
	ua          *sipgo.UserAgent
	client      *sipgo.Client
	rtpConn     *net.UDPConn
	remoteAddr  *net.UDPAddr
	codec       audio.AudioCodec
	srtpSession *SRTPSession
	localSRTP   SRTPKeyMaterial
	seq         atomic.Uint32
	ts          atomic.Uint32

	input  *inputProcessor
	output *pipeline.BaseOutputTransport
}

// NewTransport creates a SIP/RTP/SRTP Transport bound to an ephemeral local UDP RTP port.
func NewTransport(cfg Config) (*Transport, error) {
	if cfg.UserAgent == "" {
		cfg.UserAgent = "PipeGo"
	}
	if cfg.LocalIP == "" {
		cfg.LocalIP = "127.0.0.1"
	}
	if cfg.InputSampleRate <= 0 {
		cfg.InputSampleRate = 16000
	}
	if cfg.Resampler == nil {
		cfg.Resampler = audio.LinearResampler{}
	}
	if cfg.ChunkDuration <= 0 {
		cfg.ChunkDuration = 20 * time.Millisecond
	}
	codec := cfg.Codec
	if codec == nil {
		codec = audio.PCMUCodec{}
	}

	ua, err := sipgo.NewUA(sipgo.WithUserAgent(cfg.UserAgent))
	if err != nil {
		return nil, fmt.Errorf("new sip user agent: %w", err)
	}

	rtpConn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.ParseIP(cfg.LocalIP), Port: 0})
	if err != nil {
		_ = ua.Close()
		return nil, fmt.Errorf("listen rtp udp: %w", err)
	}

	var localKM SRTPKeyMaterial
	if cfg.EnableSRTP {
		localKM, err = GenerateSRTPKeyMaterial()
		if err != nil {
			_ = rtpConn.Close()
			_ = ua.Close()
			return nil, err
		}
	}

	t := &Transport{
		cfg:       cfg,
		ua:        ua,
		rtpConn:   rtpConn,
		codec:     codec,
		localSRTP: localKM,
	}
	t.input = &inputProcessor{transport: t}
	t.input.BaseProcessor = pipeline.NewBaseProcessor("SIPInput", t.input.handleFrame)
	t.output = pipeline.NewBaseOutputTransport("SIPOutput", pipeline.OutputTransportConfig{
		SampleRate:    cfg.InputSampleRate,
		NumChannels:   1,
		ChunkDuration: cfg.ChunkDuration,
		Resample:      cfg.Resampler.Resample,
		WriteAudio: func(_ context.Context, pcm []byte, sampleRate, _ int) error {
			return t.sendRTP(pcm, sampleRate)
		},
		WriteDTMF: func(_ context.Context, digit string) error {
			return t.SendDTMF(digit)
		},
		OnEnd: func(_ context.Context) error {
			return t.Close()
		},
	})
	return t, nil
}

// Input returns the pipeline processor receiving RTP/SRTP audio and RFC 2833 DTMF frames.
func (t *Transport) Input() pipeline.Processor { return t.input }

// Output returns the paced BaseOutputTransport processor transmitting RTP/SRTP audio and DTMF.
func (t *Transport) Output() *pipeline.BaseOutputTransport { return t.output }

// Codec returns the negotiated or configured SIP audio codec.
func (t *Transport) Codec() audio.AudioCodec {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.codec
}

// SetSRTPSession installs an active bidirectional SRTP encryption/decryption context.
func (t *Transport) SetSRTPSession(sess *SRTPSession) {
	t.mu.Lock()
	t.srtpSession = sess
	t.mu.Unlock()
}

// LocalRTPAddr returns the local UDP address bound for RTP/SRTP media.
func (t *Transport) LocalRTPAddr() *net.UDPAddr {
	return t.rtpConn.LocalAddr().(*net.UDPAddr)
}

// SetRemoteRTPAddr sets the peer UDP address for outbound RTP/SRTP packets.
func (t *Transport) SetRemoteRTPAddr(addr string) error {
	udpAddr, err := net.ResolveUDPAddr("udp4", addr)
	if err != nil {
		return err
	}
	t.mu.Lock()
	t.remoteAddr = udpAddr
	t.mu.Unlock()
	return nil
}

// HandleInvite responds to an incoming SIP INVITE with codec negotiation (G.722/PCMA/PCMU),
// optional SDES SRTP setup, and a 200 OK SDP answer.
func (t *Transport) HandleInvite(req *sip.Request, tx sip.ServerTransaction) error {
	body := string(req.Body())
	remote, err := ParseSDPRTPAddr(body)
	if err != nil {
		res := sip.NewResponseFromRequest(req, sip.StatusBadRequest, "Invalid SDP", nil)
		return tx.Respond(res)
	}
	if err := t.SetRemoteRTPAddr(remote); err != nil {
		res := sip.NewResponseFromRequest(req, sip.StatusBadRequest, "Bad RTP Addr", nil)
		return tx.Respond(res)
	}

	negotiated := NegotiateSDPCodec(body)
	var cryptoLine string
	if tag, remoteKM, cErr := ParseSDPCryptoAttr(body); cErr == nil {
		localKM := t.localSRTP
		if len(localKM.MasterKey) == 0 {
			localKM, _ = GenerateSRTPKeyMaterial()
		}
		if sess, sErr := NewSRTPSession(localKM, remoteKM); sErr == nil {
			t.SetSRTPSession(sess)
			cryptoLine, _ = localKM.FormatSDPCryptoAttr(tag)
		}
	} else if t.cfg.EnableSRTP {
		res := sip.NewResponseFromRequest(req, sip.StatusNotAcceptableHere, "SRTP Required", nil)
		return tx.Respond(res)
	}

	t.mu.Lock()
	t.codec = negotiated
	t.mu.Unlock()

	sdp := BuildSDPOfferOrAnswer(t.cfg.LocalIP, t.LocalRTPAddr().Port, negotiated, cryptoLine)
	res := sip.NewResponseFromRequest(req, sip.StatusOK, "OK", []byte(sdp))
	res.AppendHeader(sip.NewHeader("Content-Type", "application/sdp"))
	return tx.Respond(res)
}

// HandleBye responds 200 OK to an incoming SIP BYE and emits EndFrame into the pipeline.
func (t *Transport) HandleBye(req *sip.Request, tx sip.ServerTransaction) error {
	res := sip.NewResponseFromRequest(req, sip.StatusOK, "OK", nil)
	err := tx.Respond(res)
	_ = t.input.PushFrame(context.Background(), frames.NewEndFrame(), pipeline.Downstream)
	return err
}

// Register sends a SIP REGISTER to registrarAddr (e.g. "sip:pbx.example.com:5060"),
// performing RFC 2617 Digest Authentication automatically when challenged with 401/407.
func (t *Transport) Register(ctx context.Context, registrarURI sip.Uri, expiresSec int) error {
	client, err := t.ensureClient()
	if err != nil {
		return err
	}
	if expiresSec <= 0 {
		expiresSec = 3600
	}
	req := sip.NewRequest(sip.REGISTER, registrarURI)
	req.AppendHeader(sip.NewHeader("Expires", strconv.Itoa(expiresSec)))

	res, err := client.Do(ctx, req)
	if err != nil {
		return fmt.Errorf("sip register: %w", err)
	}
	if res.StatusCode == sip.StatusOK {
		return nil
	}
	if (res.StatusCode == sip.StatusUnauthorized || res.StatusCode == sip.StatusProxyAuthRequired) && t.cfg.Username != "" {
		hdrName := "WWW-Authenticate"
		authHdrName := "Authorization"
		if res.StatusCode == sip.StatusProxyAuthRequired {
			hdrName = "Proxy-Authenticate"
			authHdrName = "Proxy-Authorization"
		}
		h := res.GetHeader(hdrName)
		if h == nil {
			return fmt.Errorf("sip register %d missing %s header", res.StatusCode, hdrName)
		}
		ch, err := ParseDigestChallenge(h.Value())
		if err != nil {
			return err
		}
		authVal := BuildDigestAuthHeader("REGISTER", registrarURI.String(), t.cfg.Username, t.cfg.Password, ch, "", "")
		authReq := sip.NewRequest(sip.REGISTER, registrarURI)
		authReq.AppendHeader(sip.NewHeader("Expires", strconv.Itoa(expiresSec)))
		authReq.AppendHeader(sip.NewHeader(authHdrName, authVal))
		res2, err := client.Do(ctx, authReq)
		if err != nil {
			return fmt.Errorf("sip authenticated register: %w", err)
		}
		if res2.StatusCode == sip.StatusOK {
			return nil
		}
		return fmt.Errorf("sip register rejected with status %d", res2.StatusCode)
	}
	return fmt.Errorf("sip register failed with status %d", res.StatusCode)
}

// Dial places an outbound SIP INVITE call to targetURI, negotiating RTP/SRTP media and sending ACK.
func (t *Transport) Dial(ctx context.Context, targetURI sip.Uri) error {
	client, err := t.ensureClient()
	if err != nil {
		return err
	}
	var cryptoAttr string
	if t.cfg.EnableSRTP {
		cryptoAttr, err = t.localSRTP.FormatSDPCryptoAttr(1)
		if err != nil {
			return err
		}
	}
	sdp := BuildSDPOfferOrAnswer(t.cfg.LocalIP, t.LocalRTPAddr().Port, t.Codec(), cryptoAttr)
	req := sip.NewRequest(sip.INVITE, targetURI)
	req.AppendHeader(sip.NewHeader("Content-Type", "application/sdp"))
	req.SetBody([]byte(sdp))

	res, err := client.Do(ctx, req)
	if err != nil {
		return fmt.Errorf("sip outbound invite: %w", err)
	}
	if (res.StatusCode == sip.StatusUnauthorized || res.StatusCode == sip.StatusProxyAuthRequired) && t.cfg.Username != "" {
		hdrName := "WWW-Authenticate"
		authHdrName := "Authorization"
		if res.StatusCode == sip.StatusProxyAuthRequired {
			hdrName = "Proxy-Authenticate"
			authHdrName = "Proxy-Authorization"
		}
		if h := res.GetHeader(hdrName); h != nil {
			if ch, cErr := ParseDigestChallenge(h.Value()); cErr == nil {
				authVal := BuildDigestAuthHeader("INVITE", targetURI.String(), t.cfg.Username, t.cfg.Password, ch, "", "")
				req2 := sip.NewRequest(sip.INVITE, targetURI)
				req2.AppendHeader(sip.NewHeader("Content-Type", "application/sdp"))
				req2.AppendHeader(sip.NewHeader(authHdrName, authVal))
				req2.SetBody([]byte(sdp))
				res, err = client.Do(ctx, req2)
				if err != nil {
					return fmt.Errorf("sip authenticated invite: %w", err)
				}
			}
		}
	}
	if res.StatusCode != sip.StatusOK {
		return fmt.Errorf("sip invite failed with status %d", res.StatusCode)
	}

	ansBody := string(res.Body())
	remoteAddr, err := ParseSDPRTPAddr(ansBody)
	if err != nil {
		return err
	}
	if err := t.SetRemoteRTPAddr(remoteAddr); err != nil {
		return err
	}
	if t.cfg.EnableSRTP {
		_, remoteKM, err := ParseSDPCryptoAttr(ansBody)
		if err != nil {
			return fmt.Errorf("outbound SRTP answer missing a=crypto: %w", err)
		}
		sess, err := NewSRTPSession(t.localSRTP, remoteKM)
		if err != nil {
			return err
		}
		t.SetSRTPSession(sess)
	}

	ack := sip.NewRequest(sip.ACK, targetURI)
	if h := res.From(); h != nil {
		ack.AppendHeader(h)
	}
	if h := res.To(); h != nil {
		ack.AppendHeader(h)
	}
	if h := res.CallID(); h != nil {
		ack.AppendHeader(h)
	}
	if h := req.CSeq(); h != nil {
		ack.AppendHeader(&sip.CSeqHeader{SeqNo: h.SeqNo, MethodName: sip.ACK})
	}
	_ = client.WriteRequest(ack)
	return nil
}

// SendDTMF transmits an RFC 2833/4733 telephone-event RTP/SRTP packet for digit.
func (t *Transport) SendDTMF(digit string) error {
	payload, err := EncodeRFC2833DTMF(RFC2833Event{
		Digit:    digit,
		End:      true,
		Volume:   10,
		Duration: 160,
	})
	if err != nil {
		return err
	}
	return t.writeRawRTPPacket(RFC2833PayloadType, payload, 160, true)
}

func (t *Transport) ensureClient() (*sipgo.Client, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.client != nil {
		return t.client, nil
	}
	if t.ua == nil {
		return nil, errors.New("sip transport closed")
	}
	cl, err := sipgo.NewClient(t.ua, sipgo.WithClientHostname(t.cfg.LocalIP))
	if err != nil {
		return nil, err
	}
	t.client = cl
	return cl, nil
}

// Close closes the RTP UDP socket, SIP Client, and SIP UserAgent.
func (t *Transport) Close() error {
	t.mu.Lock()
	conn := t.rtpConn
	cl := t.client
	ua := t.ua
	t.rtpConn = nil
	t.client = nil
	t.ua = nil
	t.mu.Unlock()
	var firstErr error
	if conn != nil {
		if err := conn.Close(); err != nil {
			firstErr = err
		}
	}
	if cl != nil {
		_ = cl.Close()
	}
	if ua != nil {
		if err := ua.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

type inputProcessor struct {
	*pipeline.BaseProcessor
	transport *Transport
}

func (in *inputProcessor) Start(ctx context.Context) error {
	if err := in.BaseProcessor.Start(ctx); err != nil {
		return err
	}
	in.Go(func() {
		in.readRTPLoop()
	})
	return nil
}

func (in *inputProcessor) Stop(ctx context.Context) error {
	_ = in.transport.Close()
	return in.BaseProcessor.Stop(ctx)
}

func (in *inputProcessor) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	return in.PushFrame(ctx, frame, dir)
}

func (in *inputProcessor) readRTPLoop() {
	buf := make([]byte, 1500)
	g722Dec := audio.NewG722Codec()
	for {
		in.transport.mu.Lock()
		conn := in.transport.rtpConn
		srtpSess := in.transport.srtpSession
		in.transport.mu.Unlock()
		if conn == nil {
			return
		}
		n, _, err := conn.ReadFromUDP(buf)
		if err != nil {
			return
		}
		rawPkt := buf[:n]
		var pkt rtp.Packet
		if srtpSess != nil {
			decrypted, dErr := srtpSess.DecryptRTP(rawPkt, &pkt.Header)
			if dErr != nil {
				continue
			}
			rawPkt = decrypted
		}
		if err := pkt.Unmarshal(rawPkt); err != nil || len(pkt.Payload) == 0 {
			continue
		}

		if pkt.PayloadType == RFC2833PayloadType {
			if ev, dErr := DecodeRFC2833DTMF(pkt.Payload); dErr == nil && ev.End {
				_ = in.PushFrame(context.Background(), frames.NewDTMFOutputFrame(ev.Digit), pipeline.Downstream)
			}
			continue
		}

		var decodedPCM []byte
		var decodedRate int
		switch pkt.PayloadType {
		case pcmuPayloadType:
			decodedPCM = audio.DecodeULaw(pkt.Payload)
			decodedRate = 8000
		case pcmaPayloadType:
			decodedPCM = audio.DecodeALaw(pkt.Payload)
			decodedRate = 8000
		case g722PayloadType:
			decodedPCM, _ = g722Dec.Decode(pkt.Payload)
			decodedRate = 16000
		default:
			c := in.transport.Codec()
			decodedPCM, _ = c.Decode(pkt.Payload)
			decodedRate = c.SampleRate()
		}
		if len(decodedPCM) == 0 {
			continue
		}
		pcm, err := in.transport.cfg.Resampler.Resample(decodedPCM, decodedRate, in.transport.cfg.InputSampleRate)
		if err != nil {
			continue
		}
		_ = in.PushFrame(context.Background(), frames.NewInputAudioRawFrame(pcm, in.transport.cfg.InputSampleRate, 1), pipeline.Downstream)
	}
}

func (t *Transport) sendRTP(pcm []byte, sampleRate int) error {
	if len(pcm) == 0 {
		return nil
	}
	codec := t.Codec()
	if sampleRate > 0 && sampleRate != codec.SampleRate() {
		var err error
		pcm, err = t.cfg.Resampler.Resample(pcm, sampleRate, codec.SampleRate())
		if err != nil {
			return err
		}
	}
	payload, err := codec.Encode(pcm)
	if err != nil || len(payload) == 0 {
		return err
	}
	pcmSamples := len(pcm) / 2
	tsAdvance := uint32(pcmSamples * codec.RTPClockRate() / codec.SampleRate())
	return t.writeRawRTPPacket(codec.PayloadType(), payload, tsAdvance, false)
}

func (t *Transport) writeRawRTPPacket(pt uint8, payload []byte, tsAdvance uint32, marker bool) error {
	t.mu.Lock()
	conn := t.rtpConn
	remote := t.remoteAddr
	srtpSess := t.srtpSession
	t.mu.Unlock()
	if conn == nil || remote == nil || len(payload) == 0 {
		return nil
	}
	seq := uint16(t.seq.Add(1))
	ts := t.ts.Add(tsAdvance)
	pkt := rtp.Packet{
		Header: rtp.Header{
			Version:        2,
			Marker:         marker,
			PayloadType:    pt,
			SequenceNumber: seq,
			Timestamp:      ts,
			SSRC:           0x50495045,
		},
		Payload: payload,
	}
	raw, err := pkt.Marshal()
	if err != nil {
		return err
	}
	if srtpSess != nil {
		raw, err = srtpSess.EncryptRTP(raw)
		if err != nil {
			return err
		}
	}
	_, err = conn.WriteToUDP(raw, remote)
	return err
}

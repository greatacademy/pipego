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

	"github.com/emiago/sipgo"
	"github.com/emiago/sipgo/sip"
	"github.com/pion/rtp"

	"github.com/greatacademy/pipego/libs/audio"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

const (
	pcmuPayloadType = 0
	pcmuClockRate   = 8000
)

// Config configures a SIP/RTP Transport.
type Config struct {
	UserAgent       string
	LocalIP         string
	InputSampleRate int
	Resampler       audio.Resampler
}

// ParseSDPRTPAddr extracts the remote RTP IP:port from an SDP offer body.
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

// Transport bridges a SIP dialog + UDP G.711 PCMU RTP stream to PipeGo Input/Output processors.
type Transport struct {
	cfg Config

	mu         sync.Mutex
	ua         *sipgo.UserAgent
	rtpConn    *net.UDPConn
	remoteAddr *net.UDPAddr
	seq        atomic.Uint32
	ts         atomic.Uint32

	input  *inputProcessor
	output *outputProcessor
}

// NewTransport creates a SIP/RTP Transport bound to an ephemeral local UDP RTP port.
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

	ua, err := sipgo.NewUA(sipgo.WithUserAgent(cfg.UserAgent))
	if err != nil {
		return nil, fmt.Errorf("new sip user agent: %w", err)
	}

	rtpConn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.ParseIP(cfg.LocalIP), Port: 0})
	if err != nil {
		_ = ua.Close()
		return nil, fmt.Errorf("listen rtp udp: %w", err)
	}

	t := &Transport{
		cfg:     cfg,
		ua:      ua,
		rtpConn: rtpConn,
	}
	t.input = &inputProcessor{transport: t}
	t.input.BaseProcessor = pipeline.NewBaseProcessor("SIPInput", t.input.handleFrame)
	t.output = &outputProcessor{transport: t}
	t.output.BaseProcessor = pipeline.NewBaseProcessor("SIPOutput", t.output.handleFrame)
	return t, nil
}

// Input returns the pipeline processor receiving RTP audio frames.
func (t *Transport) Input() pipeline.Processor { return t.input }

// Output returns the pipeline processor transmitting RTP audio frames.
func (t *Transport) Output() pipeline.Processor { return t.output }

// LocalRTPAddr returns the local UDP address bound for RTP media.
func (t *Transport) LocalRTPAddr() *net.UDPAddr {
	return t.rtpConn.LocalAddr().(*net.UDPAddr)
}

// SetRemoteRTPAddr sets the peer UDP address for outbound RTP packets.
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

// HandleInvite responds to an incoming SIP INVITE with a 200 OK PCMU SDP answer
// and configures the remote RTP endpoint.
func (t *Transport) HandleInvite(req *sip.Request, tx sip.ServerTransaction) error {
	remote, err := ParseSDPRTPAddr(string(req.Body()))
	if err != nil {
		res := sip.NewResponseFromRequest(req, sip.StatusBadRequest, "Invalid SDP", nil)
		return tx.Respond(res)
	}
	if err := t.SetRemoteRTPAddr(remote); err != nil {
		res := sip.NewResponseFromRequest(req, sip.StatusBadRequest, "Bad RTP Addr", nil)
		return tx.Respond(res)
	}
	sdp := BuildPCMUSDPAnswer(t.cfg.LocalIP, t.LocalRTPAddr().Port)
	res := sip.NewResponseFromRequest(req, sip.StatusOK, "OK", []byte(sdp))
	res.AppendHeader(sip.NewHeader("Content-Type", "application/sdp"))
	return tx.Respond(res)
}

// Close closes the RTP UDP socket and SIP UserAgent.
func (t *Transport) Close() error {
	t.mu.Lock()
	conn := t.rtpConn
	ua := t.ua
	t.rtpConn = nil
	t.ua = nil
	t.mu.Unlock()
	var firstErr error
	if conn != nil {
		if err := conn.Close(); err != nil {
			firstErr = err
		}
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
	var pkt rtp.Packet
	for {
		in.transport.mu.Lock()
		conn := in.transport.rtpConn
		in.transport.mu.Unlock()
		if conn == nil {
			return
		}
		n, _, err := conn.ReadFromUDP(buf)
		if err != nil {
			return
		}
		if err := pkt.Unmarshal(buf[:n]); err != nil || len(pkt.Payload) == 0 {
			continue
		}
		pcm8k := audio.DecodeULaw(pkt.Payload)
		pcm, err := in.transport.cfg.Resampler.Resample(pcm8k, pcmuClockRate, in.transport.cfg.InputSampleRate)
		if err != nil {
			continue
		}
		_ = in.PushFrame(context.Background(), frames.NewInputAudioRawFrame(pcm, in.transport.cfg.InputSampleRate, 1), pipeline.Downstream)
	}
}

type outputProcessor struct {
	*pipeline.BaseProcessor
	transport *Transport
}

func (out *outputProcessor) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir == pipeline.Downstream {
		switch f := frame.(type) {
		case *frames.OutputAudioRawFrame:
			if err := out.sendRTP(f.Audio, f.SampleRate); err != nil {
				return err
			}
		case *frames.TTSAudioRawFrame:
			if err := out.sendRTP(f.Audio, f.SampleRate); err != nil {
				return err
			}
		case *frames.EndFrame:
			_ = out.transport.Close()
		}
	}
	return out.PushFrame(ctx, frame, dir)
}

func (out *outputProcessor) sendRTP(pcm []byte, sampleRate int) error {
	out.transport.mu.Lock()
	conn := out.transport.rtpConn
	remote := out.transport.remoteAddr
	out.transport.mu.Unlock()
	if conn == nil || remote == nil || len(pcm) == 0 {
		return nil
	}
	pcm8k, err := out.transport.cfg.Resampler.Resample(pcm, sampleRate, pcmuClockRate)
	if err != nil {
		return err
	}
	ulaw := audio.EncodeULaw(pcm8k)
	seq := uint16(out.transport.seq.Add(1))
	ts := out.transport.ts.Add(uint32(len(ulaw)))
	pkt := rtp.Packet{
		Header: rtp.Header{
			Version:        2,
			PayloadType:    pcmuPayloadType,
			SequenceNumber: seq,
			Timestamp:      ts,
			SSRC:           0x50495045,
		},
		Payload: ulaw,
	}
	raw, err := pkt.Marshal()
	if err != nil {
		return err
	}
	_, err = conn.WriteToUDP(raw, remote)
	return err
}

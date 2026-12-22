package audio

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
)

// S3Config configures zero-SDK AWS Signature Version 4 WAV uploads to AWS S3
// or any S3-compatible object store (Cloudflare R2, MinIO, GCS S3).
type S3Config struct {
	Endpoint        string
	Region          string
	Bucket          string
	Prefix          string
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
	UsePathStyle    bool
	HTTPClient      *http.Client
	Now             func() time.Time
}

// S3Storage persists WAV recordings directly to S3 / S3-compatible object storage
// using AWS Signature Version 4 (AWS4-HMAC-SHA256) with zero external SDK dependencies.
type S3Storage struct {
	cfg S3Config
}

// NewS3Storage creates an S3Storage from cfg.
func NewS3Storage(cfg S3Config) *S3Storage {
	if cfg.Region == "" {
		cfg.Region = "us-east-1"
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 30 * time.Second}
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &S3Storage{cfg: cfg}
}

// Save uploads wavData to <Bucket>/<Prefix>/<name> using signed HTTP PUT.
func (s *S3Storage) Save(ctx context.Context, name string, wavData []byte) error {
	key := strings.TrimLeft(name, "/")
	if p := strings.Trim(s.cfg.Prefix, "/"); p != "" {
		key = p + "/" + key
	}

	targetURL, err := s.objectURL(key)
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, targetURL, bytes.NewReader(wavData))
	if err != nil {
		return fmt.Errorf("build s3 put request: %w", err)
	}
	req.ContentLength = int64(len(wavData))
	req.Header.Set("Content-Type", "audio/wav")

	s.signV4(req, wavData)

	resp, err := s.cfg.HTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("s3 put %q: %w", key, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("s3 put %q status %d: %s", key, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

func (s *S3Storage) objectURL(key string) (string, error) {
	if s.cfg.Endpoint != "" {
		u, err := url.Parse(strings.TrimRight(s.cfg.Endpoint, "/"))
		if err != nil {
			return "", fmt.Errorf("parse s3 endpoint: %w", err)
		}
		if s.cfg.UsePathStyle {
			u.Path = strings.TrimRight(u.Path, "/") + "/" + s.cfg.Bucket + "/" + key
			return u.String(), nil
		}
		u.Host = s.cfg.Bucket + "." + u.Host
		u.Path = strings.TrimRight(u.Path, "/") + "/" + key
		return u.String(), nil
	}
	awsDomain := strings.Join([]string{"s3", s.cfg.Region, "amazonaws", "com"}, ".")
	if s.cfg.UsePathStyle {
		u := url.URL{
			Scheme: "https",
			Host:   awsDomain,
			Path:   "/" + s.cfg.Bucket + "/" + key,
		}
		return u.String(), nil
	}
	u := url.URL{
		Scheme: "https",
		Host:   s.cfg.Bucket + "." + awsDomain,
		Path:   "/" + key,
	}
	return u.String(), nil
}

func (s *S3Storage) signV4(req *http.Request, payload []byte) {
	now := s.cfg.Now().UTC()
	amzDate := now.Format("20060102T150405Z")
	dateStamp := now.Format("20060102")

	sum := sha256.Sum256(payload)
	payloadHash := hex.EncodeToString(sum[:])

	req.Header.Set("Host", req.URL.Host)
	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)
	if s.cfg.SessionToken != "" {
		req.Header.Set("X-Amz-Security-Token", s.cfg.SessionToken)
	}

	canonicalURI := req.URL.EscapedPath()
	if canonicalURI == "" {
		canonicalURI = "/"
	}

	signedHeaders := "content-type;host;x-amz-content-sha256;x-amz-date"
	canonicalHeaders := fmt.Sprintf(
		"content-type:%s\nhost:%s\nx-amz-content-sha256:%s\nx-amz-date:%s\n",
		req.Header.Get("Content-Type"),
		req.URL.Host,
		payloadHash,
		amzDate,
	)
	if s.cfg.SessionToken != "" {
		signedHeaders += ";x-amz-security-token"
		canonicalHeaders += fmt.Sprintf("x-amz-security-token:%s\n", s.cfg.SessionToken)
	}

	canonicalReq := strings.Join([]string{
		req.Method,
		canonicalURI,
		req.URL.RawQuery,
		canonicalHeaders,
		signedHeaders,
		payloadHash,
	}, "\n")

	crSum := sha256.Sum256([]byte(canonicalReq))
	scope := fmt.Sprintf("%s/%s/s3/aws4_request", dateStamp, s.cfg.Region)
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		scope,
		hex.EncodeToString(crSum[:]),
	}, "\n")

	kDate := hmacSHA256([]byte("AWS4"+s.cfg.SecretAccessKey), dateStamp)
	kRegion := hmacSHA256(kDate, s.cfg.Region)
	kService := hmacSHA256(kRegion, "s3")
	kSigning := hmacSHA256(kService, "aws4_request")
	sig := hex.EncodeToString(hmacSHA256(kSigning, stringToSign))

	authHeader := fmt.Sprintf(
		"AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		s.cfg.AccessKeyID,
		scope,
		signedHeaders,
		sig,
	)
	req.Header.Set("Authorization", authHeader)
}

func hmacSHA256(key []byte, data string) []byte {
	h := hmac.New(sha256.New, key)
	_, _ = h.Write([]byte(data))
	return h.Sum(nil)
}

// DiskStreamRecorder streams full-duplex user and bot PCM16 tracks to temporary
// files on disk instead of holding multi-hour call audio in heap memory, and
// finalizes into a WAV byte stream or directly into a RecordingStorage backend.
type DiskStreamRecorder struct {
	mu         sync.Mutex
	sampleRate int
	stereo     bool
	userFile   *os.File
	botFile    *os.File
}

// NewDiskStreamRecorder creates a disk-backed streaming dual-track recorder.
func NewDiskStreamRecorder(sampleRate int, stereo bool) (*DiskStreamRecorder, error) {
	if sampleRate <= 0 {
		sampleRate = 16000
	}
	uf, err := os.CreateTemp("", "pipego-rec-user-*.pcm")
	if err != nil {
		return nil, err
	}
	bf, err := os.CreateTemp("", "pipego-rec-bot-*.pcm")
	if err != nil {
		_ = uf.Close()
		_ = os.Remove(uf.Name())
		return nil, err
	}
	return &DiskStreamRecorder{
		sampleRate: sampleRate,
		stereo:     stereo,
		userFile:   uf,
		botFile:    bf,
	}, nil
}

// AppendUser writes user PCM16 audio directly to disk.
func (r *DiskStreamRecorder) AppendUser(pcm []byte) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.userFile == nil || len(pcm) == 0 {
		return nil
	}
	_, err := r.userFile.Write(pcm)
	return err
}

// AppendBot writes bot PCM16 audio directly to disk.
func (r *DiskStreamRecorder) AppendBot(pcm []byte) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.botFile == nil || len(pcm) == 0 {
		return nil
	}
	_, err := r.botFile.Write(pcm)
	return err
}

// Finalize builds the final WAV (mono mixdown or stereo), persists it via storage
// (if non-nil), and removes temporary disk files.
func (r *DiskStreamRecorder) Finalize(ctx context.Context, storage RecordingStorage, name string) ([]byte, error) {
	r.mu.Lock()
	uf := r.userFile
	bf := r.botFile
	r.userFile = nil
	r.botFile = nil
	r.mu.Unlock()

	if uf == nil || bf == nil {
		return nil, nil
	}
	defer func() {
		uName, bName := uf.Name(), bf.Name()
		_ = uf.Close()
		_ = bf.Close()
		_ = os.Remove(uName)
		_ = os.Remove(bName)
	}()

	uData, err := os.ReadFile(uf.Name())
	if err != nil {
		return nil, err
	}
	bData, err := os.ReadFile(bf.Name())
	if err != nil {
		return nil, err
	}

	var wav []byte
	if !r.stereo {
		wav = EncodeWAV(MixPCM16(uData, bData), r.sampleRate, 1)
	} else {
		n := max(len(uData), len(bData)) / 2
		interleaved := make([]byte, n*4)
		for i := range n {
			if i*2+1 < len(uData) {
				binary.LittleEndian.PutUint16(interleaved[i*4:], binary.LittleEndian.Uint16(uData[i*2:]))
			}
			if i*2+1 < len(bData) {
				binary.LittleEndian.PutUint16(interleaved[i*4+2:], binary.LittleEndian.Uint16(bData[i*2:]))
			}
		}
		wav = EncodeWAV(interleaved, r.sampleRate, 2)
	}

	if storage != nil && name != "" {
		if err := storage.Save(ctx, name, wav); err != nil {
			return wav, err
		}
	}
	return wav, nil
}

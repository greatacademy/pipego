package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"

	webrtctransport "github.com/greatacademy/pipego/libs/transports/webrtc"
)

const defaultPublicSTUN = "stun:stun.l.google.com:19302"

type startBotRequest struct {
	Transport               string         `json:"transport,omitempty"`
	EnableDefaultIceServers bool           `json:"enableDefaultIceServers,omitempty"`
	Body                    map[string]any `json:"body,omitempty"`
}

type startICEServer struct {
	URLs []string `json:"urls"`
}

type startICEConfig struct {
	ICEServers []startICEServer `json:"iceServers"`
}

type startBotResponse struct {
	SessionID string          `json:"sessionId"`
	WebRTCURL string          `json:"webrtcUrl,omitempty"`
	ICEConfig *startICEConfig `json:"iceConfig,omitempty"`
	WSURL     string          `json:"wsUrl,omitempty"`
	WSURLAlt  string          `json:"ws_url,omitempty"`
}

type startSessionStore struct {
	mu       sync.RWMutex
	sessions map[string]map[string]any
}

func newStartSessionStore() *startSessionStore {
	return &startSessionStore{sessions: make(map[string]map[string]any)}
}

func (s *startSessionStore) create(body map[string]any) (string, error) {
	id, err := newUUIDv4()
	if err != nil {
		return "", err
	}
	s.mu.Lock()
	s.sessions[id] = body
	s.mu.Unlock()
	return id, nil
}

func (s *startSessionStore) exists(id string) bool {
	s.mu.RLock()
	_, ok := s.sessions[id]
	s.mu.RUnlock()
	return ok
}

// registerStartRoutes mounts Pipecat-compatible POST /start (for Web, iOS,
// Android, and C++ startBotAndConnect flows) and session-scoped SmallWebRTC
// routes (/sessions/{sessionId}/api/offer) with CORS preflight support.
func registerStartRoutes(mux *http.ServeMux, cfg BotConfig, webrtcHandler *webrtctransport.RequestHandler) {
	sessions := newStartSessionStore()

	mux.HandleFunc("OPTIONS /start", func(w http.ResponseWriter, _ *http.Request) {
		writeStartCORSHeaders(w)
		w.WriteHeader(http.StatusNoContent)
	})

	mux.HandleFunc("POST /start", func(w http.ResponseWriter, r *http.Request) {
		writeStartCORSHeaders(w)

		var req startBotRequest
		if r.Body != nil {
			dec := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
			if err := dec.Decode(&req); err != nil && !errors.Is(err, io.EOF) {
				writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid start request JSON: %v", err))
				return
			}
		}

		transport := resolveStartTransport(req.Transport, cfg.Transport)
		sessionID, err := sessions.create(req.Body)
		if err != nil {
			writeJSONError(w, http.StatusInternalServerError, fmt.Sprintf("create session: %v", err))
			return
		}

		scheme, wsScheme := requestSchemes(r)
		host := r.Host
		if host == "" {
			host = "localhost:7860"
		}

		resp := startBotResponse{SessionID: sessionID}
		switch transport {
		case "webrtc", "smallwebrtc":
			resp.WebRTCURL = fmt.Sprintf("%s://%s/sessions/%s/api/offer", scheme, host, sessionID)
			if req.EnableDefaultIceServers {
				resp.ICEConfig = &startICEConfig{
					ICEServers: []startICEServer{{URLs: []string{defaultPublicSTUN}}},
				}
			}
		case "websocket", "ws", "protobuf", "pipecat-ws", "rtvi":
			wsURL := fmt.Sprintf("%s://%s/ws", wsScheme, host)
			resp.WSURL = wsURL
			resp.WSURLAlt = wsURL
		default:
			writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("unsupported start transport %q (expected webrtc or websocket)", transport))
			return
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	})

	mux.HandleFunc("OPTIONS /sessions/{sessionId}/api/offer", func(w http.ResponseWriter, _ *http.Request) {
		writeStartCORSHeaders(w)
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /sessions/{sessionId}/api/offer", func(w http.ResponseWriter, r *http.Request) {
		writeStartCORSHeaders(w)
		if !sessions.exists(r.PathValue("sessionId")) {
			writeJSONError(w, http.StatusNotFound, "unknown or expired sessionId")
			return
		}
		webrtcHandler.ServeOffer(w, r)
	})
	mux.HandleFunc("PATCH /sessions/{sessionId}/api/offer", func(w http.ResponseWriter, r *http.Request) {
		writeStartCORSHeaders(w)
		if !sessions.exists(r.PathValue("sessionId")) {
			writeJSONError(w, http.StatusNotFound, "unknown or expired sessionId")
			return
		}
		webrtcHandler.ServePatch(w, r)
	})
}

func resolveStartTransport(requested, serverDefault string) string {
	t := strings.ToLower(strings.TrimSpace(requested))
	if t != "" {
		return t
	}
	switch strings.ToLower(strings.TrimSpace(serverDefault)) {
	case "websocket", "ws", "protobuf", "pipecat-ws", "rtvi":
		return "websocket"
	default:
		return "webrtc"
	}
}

func requestSchemes(r *http.Request) (httpScheme, wsScheme string) {
	isTLS := r.TLS != nil || strings.EqualFold(strings.TrimSpace(r.Header.Get("X-Forwarded-Proto")), "https")
	if isTLS {
		return "https", "wss"
	}
	return "http", "ws"
}

func writeStartCORSHeaders(w http.ResponseWriter) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PATCH, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
}

func writeJSONError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

func newUUIDv4() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%s-%s-%s-%s-%s",
		hex.EncodeToString(b[0:4]),
		hex.EncodeToString(b[4:6]),
		hex.EncodeToString(b[6:8]),
		hex.EncodeToString(b[8:10]),
		hex.EncodeToString(b[10:16]),
	), nil
}

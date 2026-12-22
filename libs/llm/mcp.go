package llm

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
)

// MCPResource describes a resource exposed by an MCP server (`resources/list`).
type MCPResource struct {
	URI         string `json:"uri"`
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	MIMEType    string `json:"mimeType,omitempty"`
}

// MCPPrompt describes a prompt template exposed by an MCP server (`prompts/list`).
type MCPPrompt struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

type mcpTransport interface {
	call(ctx context.Context, id uint64, method string, params any) (json.RawMessage, error)
	notify(ctx context.Context, method string, params any) error
	close() error
}

// MCPClient connects to a Model Context Protocol (MCP) JSON-RPC 2.0 server over
// Streamable HTTP (JSON + SSE + `Mcp-Session-Id`) or Stdio subprocess pipes,
// performs protocol initialization, discovers tools/resources/prompts, and registers
// tools into an llm.Context.
type MCPClient struct {
	tr    mcpTransport
	reqID atomic.Uint64
}

// MCPConfig configures a Streamable HTTP / HTTP+SSE MCPClient.
type MCPConfig struct {
	Endpoint   string
	Headers    map[string]string
	HTTPClient *http.Client
}

// StdioMCPConfig configures a local subprocess MCPClient communicating over stdin/stdout.
type StdioMCPConfig struct {
	Command string
	Args    []string
	Env     []string
	Dir     string
}

type jsonRPCRequest struct {
	JSONRPC string `json:"jsonrpc"`
	ID      uint64 `json:"id,omitempty"`
	Method  string `json:"method"`
	Params  any    `json:"params,omitempty"`
}

type jsonRPCResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      uint64          `json:"id"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error,omitempty"`
}

// NewMCPClient creates a Streamable HTTP MCPClient supporting both `application/json`
// and `text/event-stream` (SSE) responses as well as stateful `Mcp-Session-Id` headers.
func NewMCPClient(cfg MCPConfig) *MCPClient {
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{}
	}
	return &MCPClient{
		tr: &httpMCPTransport{
			endpoint: cfg.Endpoint,
			headers:  cfg.Headers,
			client:   hc,
		},
	}
}

// NewStdioMCPClient launches a local MCP subprocess and speaks newline-delimited JSON-RPC 2.0 over stdio.
func NewStdioMCPClient(ctx context.Context, cfg StdioMCPConfig) (*MCPClient, error) {
	if cfg.Command == "" {
		return nil, errors.New("mcp stdio command is required")
	}
	cmd := exec.CommandContext(ctx, cfg.Command, cfg.Args...)
	if cfg.Dir != "" {
		cmd.Dir = cfg.Dir
	}
	if len(cfg.Env) > 0 {
		cmd.Env = cfg.Env
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("mcp stdio stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("mcp stdio stdout pipe: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("mcp start %q: %w", cfg.Command, err)
	}
	st := &stdioMCPTransport{
		cmd:     cmd,
		stdin:   stdin,
		stdout:  stdout,
		pending: make(map[uint64]chan jsonRPCResponse),
		done:    make(chan struct{}),
	}
	go st.readLoop()
	return &MCPClient{tr: st}, nil
}

// Close closes the underlying MCP transport (terminating subprocesses for Stdio clients).
func (m *MCPClient) Close() error {
	if m.tr == nil {
		return nil
	}
	return m.tr.close()
}

// Initialize performs the standard MCP `initialize` + `notifications/initialized` handshake.
func (m *MCPClient) Initialize(ctx context.Context) error {
	_, err := m.call(ctx, "initialize", map[string]any{
		"protocolVersion": "2025-03-26",
		"capabilities":    map[string]any{},
		"clientInfo": map[string]any{
			"name":    "pipego",
			"version": "1.0.0",
		},
	})
	if err != nil {
		return err
	}
	return m.tr.notify(ctx, "notifications/initialized", map[string]any{})
}

func (m *MCPClient) call(ctx context.Context, method string, params any) (json.RawMessage, error) {
	return m.tr.call(ctx, m.reqID.Add(1), method, params)
}

// ListTools queries `tools/list` and returns ToolSchemas.
func (m *MCPClient) ListTools(ctx context.Context) ([]ToolSchema, error) {
	raw, err := m.call(ctx, "tools/list", map[string]any{})
	if err != nil {
		return nil, err
	}
	var parsed struct {
		Tools []struct {
			Name        string         `json:"name"`
			Description string         `json:"description"`
			InputSchema map[string]any `json:"inputSchema"`
		} `json:"tools"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, err
	}
	out := make([]ToolSchema, 0, len(parsed.Tools))
	for _, t := range parsed.Tools {
		out = append(out, ToolSchema{
			Name:        t.Name,
			Description: t.Description,
			Parameters:  t.InputSchema,
		})
	}
	return out, nil
}

// CallTool invokes `tools/call` on the MCP server.
func (m *MCPClient) CallTool(ctx context.Context, name string, args map[string]any) (any, error) {
	raw, err := m.call(ctx, "tools/call", map[string]any{
		"name":      name,
		"arguments": args,
	})
	if err != nil {
		return nil, err
	}
	var out any
	if err := json.Unmarshal(raw, &out); err != nil {
		return string(raw), nil
	}
	return out, nil
}

// ListResources queries `resources/list` on the MCP server.
func (m *MCPClient) ListResources(ctx context.Context) ([]MCPResource, error) {
	raw, err := m.call(ctx, "resources/list", map[string]any{})
	if err != nil {
		return nil, err
	}
	var parsed struct {
		Resources []MCPResource `json:"resources"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, err
	}
	return parsed.Resources, nil
}

// ReadResource invokes `resources/read` for uri and returns the raw contents result.
func (m *MCPClient) ReadResource(ctx context.Context, uri string) (any, error) {
	raw, err := m.call(ctx, "resources/read", map[string]any{"uri": uri})
	if err != nil {
		return nil, err
	}
	var out any
	if err := json.Unmarshal(raw, &out); err != nil {
		return string(raw), nil
	}
	return out, nil
}

// ListPrompts queries `prompts/list` on the MCP server.
func (m *MCPClient) ListPrompts(ctx context.Context) ([]MCPPrompt, error) {
	raw, err := m.call(ctx, "prompts/list", map[string]any{})
	if err != nil {
		return nil, err
	}
	var parsed struct {
		Prompts []MCPPrompt `json:"prompts"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, err
	}
	return parsed.Prompts, nil
}

// GetPrompt invokes `prompts/get` with optional template arguments.
func (m *MCPClient) GetPrompt(ctx context.Context, name string, args map[string]string) (any, error) {
	raw, err := m.call(ctx, "prompts/get", map[string]any{
		"name":      name,
		"arguments": args,
	})
	if err != nil {
		return nil, err
	}
	var out any
	if err := json.Unmarshal(raw, &out); err != nil {
		return string(raw), nil
	}
	return out, nil
}

// RegisterTools discovers all MCP tools and registers them into lctx.
func (m *MCPClient) RegisterTools(ctx context.Context, lctx *Context) ([]ToolSchema, error) {
	schemas, err := m.ListTools(ctx)
	if err != nil {
		return nil, err
	}
	for _, s := range schemas {
		toolName := s.Name
		lctx.RegisterTool(Tool{
			Schema:            s,
			CancelOnInterrupt: true,
			Handler: func(cctx context.Context, args map[string]any) (any, error) {
				return m.CallTool(cctx, toolName, args)
			},
		})
	}
	return schemas, nil
}

// Streamable HTTP + SSE MCP transport.
type httpMCPTransport struct {
	endpoint  string
	headers   map[string]string
	client    *http.Client
	mu        sync.RWMutex
	sessionID string
}

func (h *httpMCPTransport) SessionID() string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.sessionID
}

func (h *httpMCPTransport) notify(ctx context.Context, method string, params any) error {
	body, err := json.Marshal(jsonRPCRequest{
		JSONRPC: "2.0",
		Method:  method,
		Params:  params,
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	h.decorateHeaders(req)
	resp, err := h.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	h.captureSession(resp)
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64*1024))
	return nil
}

func (h *httpMCPTransport) call(ctx context.Context, id uint64, method string, params any) (json.RawMessage, error) {
	body, err := json.Marshal(jsonRPCRequest{
		JSONRPC: "2.0",
		ID:      id,
		Method:  method,
		Params:  params,
	})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	h.decorateHeaders(req)

	resp, err := h.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("mcp %s: %w", method, err)
	}
	defer resp.Body.Close()
	h.captureSession(resp)

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("mcp %s status %d: %s", method, resp.StatusCode, string(raw))
	}

	ct := strings.ToLower(resp.Header.Get("Content-Type"))
	var rpcResp jsonRPCResponse
	if strings.Contains(ct, "text/event-stream") {
		rpcResp, err = decodeSSERPCResponse(raw, id)
		if err != nil {
			return nil, fmt.Errorf("mcp %s sse decode: %w", method, err)
		}
	} else {
		if err := json.Unmarshal(raw, &rpcResp); err != nil {
			return nil, fmt.Errorf("mcp %s decode: %w", method, err)
		}
	}
	if rpcResp.Error != nil {
		return nil, fmt.Errorf("mcp %s error %d: %s", method, rpcResp.Error.Code, rpcResp.Error.Message)
	}
	return rpcResp.Result, nil
}

func (h *httpMCPTransport) decorateHeaders(req *http.Request) {
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	for k, v := range h.headers {
		req.Header.Set(k, v)
	}
	if sid := h.SessionID(); sid != "" {
		req.Header.Set("Mcp-Session-Id", sid)
	}
}

func (h *httpMCPTransport) captureSession(resp *http.Response) {
	if sid := resp.Header.Get("Mcp-Session-Id"); sid != "" {
		h.mu.Lock()
		h.sessionID = sid
		h.mu.Unlock()
	}
}

func (*httpMCPTransport) close() error { return nil }

func decodeSSERPCResponse(raw []byte, wantID uint64) (jsonRPCResponse, error) {
	var last jsonRPCResponse
	found := false
	for line := range strings.SplitSeq(string(raw), "\n") {
		line = strings.TrimSpace(line)
		data, ok := strings.CutPrefix(line, "data:")
		if !ok {
			continue
		}
		data = strings.TrimSpace(data)
		if data == "" {
			continue
		}
		var candidate jsonRPCResponse
		if json.Unmarshal([]byte(data), &candidate) == nil && (candidate.Result != nil || candidate.Error != nil) {
			last = candidate
			found = true
			if candidate.ID == wantID {
				return candidate, nil
			}
		}
	}
	if found {
		return last, nil
	}
	return jsonRPCResponse{}, errors.New("no JSON-RPC response event found in SSE stream")
}

// Stdio subprocess MCP transport.
type stdioMCPTransport struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout io.ReadCloser

	writeMu sync.Mutex
	mu      sync.Mutex
	pending map[uint64]chan jsonRPCResponse
	done    chan struct{}
}

func (s *stdioMCPTransport) readLoop() {
	defer close(s.done)
	scanner := bufio.NewScanner(s.stdout)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		var resp jsonRPCResponse
		if json.Unmarshal(line, &resp) != nil || resp.ID == 0 {
			continue
		}
		s.mu.Lock()
		ch, ok := s.pending[resp.ID]
		if ok {
			delete(s.pending, resp.ID)
		}
		s.mu.Unlock()
		if ok {
			ch <- resp
		}
	}
}

func (s *stdioMCPTransport) notify(_ context.Context, method string, params any) error {
	b, err := json.Marshal(jsonRPCRequest{
		JSONRPC: "2.0",
		Method:  method,
		Params:  params,
	})
	if err != nil {
		return err
	}
	b = append(b, '\n')
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_, err = s.stdin.Write(b)
	return err
}

func (s *stdioMCPTransport) call(ctx context.Context, id uint64, method string, params any) (json.RawMessage, error) {
	ch := make(chan jsonRPCResponse, 1)
	s.mu.Lock()
	s.pending[id] = ch
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.pending, id)
		s.mu.Unlock()
	}()

	b, err := json.Marshal(jsonRPCRequest{
		JSONRPC: "2.0",
		ID:      id,
		Method:  method,
		Params:  params,
	})
	if err != nil {
		return nil, err
	}
	b = append(b, '\n')

	s.writeMu.Lock()
	_, wErr := s.stdin.Write(b)
	s.writeMu.Unlock()
	if wErr != nil {
		return nil, fmt.Errorf("mcp stdio write: %w", wErr)
	}

	select {
	case resp := <-ch:
		if resp.Error != nil {
			return nil, fmt.Errorf("mcp %s error %d: %s", method, resp.Error.Code, resp.Error.Message)
		}
		return resp.Result, nil
	case <-s.done:
		return nil, errors.New("mcp stdio server exited unexpectedly")
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *stdioMCPTransport) close() error {
	if s.stdin != nil {
		_ = s.stdin.Close()
	}
	if s.stdout != nil {
		_ = s.stdout.Close()
	}
	if s.cmd != nil && s.cmd.Process != nil {
		_ = s.cmd.Process.Kill()
		_ = s.cmd.Wait()
	}
	return nil
}

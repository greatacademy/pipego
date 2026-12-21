package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
)

// MCPClient connects to a Model Context Protocol (MCP) JSON-RPC 2.0 server over
// HTTP, discovers tools via `tools/list`, and registers them into an llm.Context
// so any LLM provider can invoke them transparently.
type MCPClient struct {
	endpoint string
	headers  map[string]string
	client   *http.Client
	reqID    atomic.Uint64
}

// MCPConfig configures an MCPClient.
type MCPConfig struct {
	Endpoint   string
	Headers    map[string]string
	HTTPClient *http.Client
}

// NewMCPClient creates an MCPClient for the given JSON-RPC HTTP endpoint.
func NewMCPClient(cfg MCPConfig) *MCPClient {
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{}
	}
	return &MCPClient{
		endpoint: cfg.Endpoint,
		headers:  cfg.Headers,
		client:   hc,
	}
}

type jsonRPCRequest struct {
	JSONRPC string `json:"jsonrpc"`
	ID      uint64 `json:"id"`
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

func (m *MCPClient) call(ctx context.Context, method string, params any) (json.RawMessage, error) {
	body, err := json.Marshal(jsonRPCRequest{
		JSONRPC: "2.0",
		ID:      m.reqID.Add(1),
		Method:  method,
		Params:  params,
	})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, m.endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range m.headers {
		req.Header.Set(k, v)
	}
	resp, err := m.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("mcp %s: %w", method, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("mcp %s status %d: %s", method, resp.StatusCode, string(raw))
	}
	var rpcResp jsonRPCResponse
	if err := json.Unmarshal(raw, &rpcResp); err != nil {
		return nil, fmt.Errorf("mcp %s decode: %w", method, err)
	}
	if rpcResp.Error != nil {
		return nil, fmt.Errorf("mcp %s error %d: %s", method, rpcResp.Error.Code, rpcResp.Error.Message)
	}
	return rpcResp.Result, nil
}

// ListTools queries the MCP server's `tools/list` endpoint and returns ToolSchemas.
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

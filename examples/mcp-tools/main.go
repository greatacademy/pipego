// Example mcp-tools demonstrates discovering and invoking Model Context Protocol
// (MCP) tools, resources, and prompts over Streamable HTTP JSON-RPC 2.0 and
// registering them dynamically into an llm.Context (mirroring Pipecat examples/mcp).
package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"

	"github.com/greatacademy/pipego/libs/llm"
)

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      uint64          `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

// newDemoMCPHandler builds a minimal in-process MCP JSON-RPC 2.0 server so the
// example runs offline without an external MCP server.
func newDemoMCPHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req rpcRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Mcp-Session-Id", "demo-mcp-session")

		var result any
		switch req.Method {
		case "initialize":
			result = map[string]any{
				"protocolVersion": "2025-03-26",
				"capabilities":    map[string]any{"tools": map[string]any{}, "resources": map[string]any{}},
				"serverInfo":      map[string]any{"name": "pipego-demo-mcp", "version": "1.0.0"},
			}
		case "notifications/initialized":
			w.WriteHeader(http.StatusAccepted)
			return
		case "tools/list":
			result = map[string]any{
				"tools": []map[string]any{
					{
						"name":        "lookup_flight",
						"description": "Look up flight status by flight code",
						"inputSchema": map[string]any{
							"type":       "object",
							"properties": map[string]any{"code": map[string]any{"type": "string"}},
							"required":   []string{"code"},
						},
					},
				},
			}
		case "tools/call":
			var params struct {
				Name      string         `json:"name"`
				Arguments map[string]any `json:"arguments"`
			}
			_ = json.Unmarshal(req.Params, &params)
			result = map[string]any{
				"content": []map[string]any{
					{"type": "text", "text": "Flight " + stringArg(params.Arguments["code"]) + " is on time at Gate B12."},
				},
			}
		case "resources/list":
			result = map[string]any{
				"resources": []map[string]any{
					{"uri": "pipego://policy/baggage", "name": "Baggage Policy", "mimeType": "text/plain"},
				},
			}
		default:
			result = map[string]any{}
		}

		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      req.ID,
			"result":  result,
		})
	})
}

func stringArg(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return "UNKNOWN"
}

func runMCPDiscoveryAndCall(ctx context.Context, endpoint string) (int, any, error) {
	client := llm.NewMCPClient(llm.MCPConfig{Endpoint: endpoint})
	defer func() { _ = client.Close() }()

	if err := client.Initialize(ctx); err != nil {
		return 0, nil, err
	}
	lctx := llm.NewContext(llm.Message{Role: llm.RoleSystem, Content: "You are a travel assistant."})
	tools, err := client.RegisterTools(ctx, lctx)
	if err != nil {
		return 0, nil, err
	}
	res, err := lctx.InvokeTool(ctx, "lookup_flight", map[string]any{"code": "PG101"})
	if err != nil {
		return len(tools), nil, err
	}
	return len(tools), res, nil
}

func main() {
	endpoint := os.Getenv("MCP_ENDPOINT")
	if endpoint == "" {
		srv := httptest.NewServer(newDemoMCPHandler())
		defer srv.Close()
		endpoint = srv.URL
	}
	nTools, res, err := runMCPDiscoveryAndCall(context.Background(), endpoint)
	if err != nil {
		slog.Error("mcp example failed", "error", err)
		os.Exit(1)
	}
	slog.Info("mcp tools discovered and invoked", "tools", nTools, "result", res)
}

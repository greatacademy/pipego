package main

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMCPToolsExample(t *testing.T) {
	srv := httptest.NewServer(newDemoMCPHandler())
	defer srv.Close()

	nTools, res, err := runMCPDiscoveryAndCall(t.Context(), srv.URL)
	if err != nil {
		t.Fatalf("runMCPDiscoveryAndCall: %v", err)
	}
	if nTools != 1 {
		t.Fatalf("registered tools = %d, want 1", nTools)
	}
	raw, _ := json.Marshal(res)
	if !strings.Contains(string(raw), "PG101") || !strings.Contains(string(raw), "Gate B12") {
		t.Fatalf("unexpected MCP tool result: %s", raw)
	}
}

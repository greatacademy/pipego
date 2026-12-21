package main

import "testing"

func TestFunctionCallingExample(t *testing.T) {
	lctx := buildToolContext()
	res, err := lctx.InvokeTool(t.Context(), "get_weather", map[string]any{"city": "Tokyo"})
	if err != nil {
		t.Fatalf("InvokeTool: %v", err)
	}
	m, ok := res.(map[string]any)
	if !ok || m["city"] != "Tokyo" {
		t.Fatalf("unexpected tool result: %#v", res)
	}
}

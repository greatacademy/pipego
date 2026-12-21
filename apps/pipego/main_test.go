package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestCLIVersionAndEvalSmoke(t *testing.T) {
	var out bytes.Buffer
	cmd := newRootCmd()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"version"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("version failed: %v", err)
	}
	if !strings.Contains(out.String(), "pipego ") {
		t.Fatalf("unexpected version output: %q", out.String())
	}

	out.Reset()
	cmd = newRootCmd()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"eval-smoke"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("eval-smoke failed: %v", err)
	}
	if !strings.Contains(out.String(), `"passed": true`) {
		t.Fatalf("expected smoke eval to pass, got: %s", out.String())
	}
}

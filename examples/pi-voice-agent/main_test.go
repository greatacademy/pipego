package main

import (
	"testing"
)

func TestSplitModelSpec(t *testing.T) {
	p, m := splitModelSpec("openai/gpt-5")
	if p != "openai" || m != "gpt-5" {
		t.Fatalf("got (%q, %q), want (openai, gpt-5)", p, m)
	}
	p2, m2 := splitModelSpec("gpt-5")
	if p2 != "" || m2 != "gpt-5" {
		t.Fatalf("got (%q, %q), want ('', gpt-5)", p2, m2)
	}
}

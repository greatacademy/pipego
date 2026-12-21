package main

import "testing"

func TestExpressiveTTSExample(t *testing.T) {
	got := formatExpressiveUtterance("Great news <laugh> we shipped!")
	if got != "Great news [laughter] we shipped!" {
		t.Fatalf("got = %q", got)
	}
}

package main

import "testing"

func TestMoQAgentExample(t *testing.T) {
	gotAudio, gotCtrl, err := runMoQDemo(t.Context())
	if err != nil {
		t.Fatalf("runMoQDemo: %v", err)
	}
	if !gotAudio || !gotCtrl {
		t.Fatalf("expected MoQ audio (%v) and control (%v) loopback", gotAudio, gotCtrl)
	}
}

package text_test

import (
	"strings"
	"testing"

	text "github.com/greatacademy/pipego/libs/text/go"
)

func TestSpokenVoiceTransforms(t *testing.T) {
	fmtFn := text.DefaultVoiceFormatter()
	raw := "## Invoice\nPay **$42.50** by 2026-12-22 (98.5% discount) at help@example.com or (415) 555-0192 within 20ms."
	got := fmtFn(raw)

	checks := []string{
		"42 dollars and 50 cents",
		"December 22, 2026",
		"98.5 percent",
		"help at example dot com",
		"four one five, five five five, zero one nine two",
		"20 milliseconds",
	}
	for _, want := range checks {
		if !strings.Contains(got, want) {
			t.Fatalf("formatted text %q missing %q", got, want)
		}
	}
	if strings.Contains(got, "**") || strings.Contains(got, "##") {
		t.Fatalf("markdown remained in formatted text: %q", got)
	}

	chain := text.ChainTransforms(
		text.AcronymsTransform("RTVI", "SIP"),
		text.PronunciationsTransform(map[string]string{"PipeGo": "pipe go"}),
		text.NumbersTransform,
	)
	out := chain("PipeGo supports 42 RTVI and SIP calls")
	if !strings.Contains(out, "pipe go") || !strings.Contains(out, "forty-two") || !strings.Contains(out, "R T V I") {
		t.Fatalf("unexpected custom transform output: %q", out)
	}
}

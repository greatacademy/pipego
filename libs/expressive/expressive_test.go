package expressive_test

import (
	"strings"
	"testing"

	"github.com/greatacademy/pipego/libs/expressive"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/llm"
	"github.com/greatacademy/pipego/libs/pipeline"
)

func TestPerceptionReadersAndToneTaggerCooldown(t *testing.T) {
	store := expressive.NewPerceptionStore()
	toneReader := expressive.NewToneReader(store)
	tagger := expressive.NewToneTaggerProcessor(
		expressive.DefaultPolicy(expressive.PolicyBalanced),
		store,
		llm.NewCartesiaExpressionAdapter(),
	)

	res, err := pipeline.RunTest(
		t.Context(),
		[]pipeline.Processor{toneReader, tagger},
		frames.NewTranscriptionFrame("This app is broken and frustrating!", "u1", "en"),
		frames.NewLLMFullResponseStartFrame(),
		frames.NewLLMTextFrame("I am right here to fix it for you."),
		frames.NewLLMFullResponseEndFrame(),
		// Turn 2 should observe CooldownTurns=1 and suppress tags.
		frames.NewLLMFullResponseStartFrame(),
		frames.NewLLMTextFrame("<laugh> All fixed now."),
		frames.NewLLMFullResponseEndFrame(),
	)
	if err != nil {
		t.Fatalf("RunTest Expressive: %v", err)
	}

	var llmOuts []string
	for _, f := range res.Downstream {
		if lf, ok := f.(*frames.LLMTextFrame); ok {
			llmOuts = append(llmOuts, lf.Text)
		}
	}
	if len(llmOuts) != 2 {
		t.Fatalf("expected 2 LLMTextFrames, got %v", llmOuts)
	}
	if !strings.Contains(llmOuts[0], "calm") {
		t.Fatalf("expected empathetic calm tag on frustrated turn 1, got %q", llmOuts[0])
	}
	if strings.Contains(llmOuts[1], "laughter") || strings.Contains(llmOuts[1], "<laugh>") {
		t.Fatalf("expected cooldown to strip expressive tag on turn 2, got %q", llmOuts[1])
	}

	instr := expressive.BuildInstructions(expressive.DefaultPolicy(expressive.PolicyConservative), store.Snapshot())
	if !strings.Contains(instr, "<calm>") || !strings.Contains(instr, "frustrated") {
		t.Fatalf("unexpected BuildInstructions output: %q", instr)
	}
}

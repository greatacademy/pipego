package text_test

import (
	"testing"

	text "github.com/greatacademy/pipego/libs/text/go"
)

func TestWASMTextEngine(t *testing.T) {
	rt, err := text.NewRuntime(t.Context())
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}
	defer func() { _ = rt.Close(t.Context()) }()

	sess, err := rt.NewSession(t.Context())
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer func() { _ = sess.Close(t.Context()) }()

	got, err := sess.PushSentenceChunk(t.Context(), "Hello Dr. Smith. How are you? ")
	if err != nil {
		t.Fatalf("PushSentenceChunk: %v", err)
	}
	if len(got) != 2 || got[0] != "Hello Dr. Smith." || got[1] != "How are you?" {
		t.Fatalf("got = %v", got)
	}

	cleaned, err := sess.StripMarkdown(t.Context(), "**Bold** [link](https://x.io)")
	if err != nil || cleaned != "Bold link" {
		t.Fatalf("StripMarkdown: got = %q, err = %v", cleaned, err)
	}

	segs, err := sess.ParseExpressive(t.Context(), "Hi [laugh] there")
	if err != nil || len(segs) != 3 || segs[1].Kind != "tag" || segs[1].Value != "laugh" {
		t.Fatalf("ParseExpressive: got = %+v, err = %v", segs, err)
	}
}

// source: tests/test_skip_tags_aggregator.py, tests/test_word_count.py
func TestSkipTagsAggregatorAndWordCount(t *testing.T) {
	agg := text.NewSkipTagsAggregator("<spell>", "</spell>")
	if out := agg.Push("Code is <spell>A. B. "); len(out) != 0 {
		t.Fatalf("should not split inside <spell> tag, got = %v", out)
	}
	out := agg.Push("C.</spell> Done. ")
	if len(out) != 2 || out[0] != "Code is <spell>A. B. C.</spell>" || out[1] != "Done." {
		t.Fatalf("unexpected SkipTags output: %v", out)
	}
	if got := text.WordCount("hello brave new world"); got != 4 {
		t.Fatalf("WordCount: got = %d, want = 4", got)
	}
}

package text

import "strings"

// SkipTagsAggregator buffers streamed text and suppresses sentence splitting
// while inside a configured open/close tag pair (e.g. `<spell>...</spell>`).
type SkipTagsAggregator struct {
	openTag  string
	closeTag string
	inTag    bool
	buf      strings.Builder
}

// NewSkipTagsAggregator creates a SkipTagsAggregator for openTag and closeTag.
func NewSkipTagsAggregator(openTag, closeTag string) *SkipTagsAggregator {
	return &SkipTagsAggregator{openTag: openTag, closeTag: closeTag}
}

// Push feeds a text chunk and returns completed chunks outside skipped tags.
func (a *SkipTagsAggregator) Push(chunk string) []string {
	a.buf.WriteString(chunk)
	var out []string
	for {
		s := a.buf.String()
		if !a.inTag {
			if idx := strings.Index(s, a.openTag); idx >= 0 {
				a.inTag = true
				continue
			}
			if idx := strings.IndexAny(s, ".!?"); idx >= 0 && idx+1 < len(s) && s[idx+1] == ' ' {
				seg := strings.TrimSpace(s[:idx+1])
				rest := s[idx+2:]
				a.buf.Reset()
				a.buf.WriteString(rest)
				if seg != "" {
					out = append(out, seg)
				}
				continue
			}
			break
		}
		// Inside tag: wait for closeTag before emitting.
		if idx := strings.Index(s, a.closeTag); idx >= 0 {
			a.inTag = false
			end := idx + len(a.closeTag)
			seg := strings.TrimSpace(s[:end])
			rest := s[end:]
			a.buf.Reset()
			a.buf.WriteString(rest)
			if seg != "" {
				out = append(out, seg)
			}
			continue
		}
		break
	}
	return out
}

// Flush returns any remaining buffered text.
func (a *SkipTagsAggregator) Flush() string {
	s := strings.TrimSpace(a.buf.String())
	a.buf.Reset()
	a.inTag = false
	return s
}

// WordCount returns the number of whitespace-separated words in s.
func WordCount(s string) int {
	return len(strings.Fields(s))
}

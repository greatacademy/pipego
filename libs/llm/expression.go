package llm

import (
	"regexp"
	"slices"
	"strings"
)

// ExpressionCapabilities declares what expressive cues a TTS provider performs.
type ExpressionCapabilities struct {
	AllowsFreeTextDelivery bool
	AllowsFreeTextSounds   bool
	Deliveries             []string
	Sounds                 []string
}

// ExpressionAdapter translates universal expressive markup (e.g. `<laugh>`, `<whisper>`)
// into provider-specific TTS markup (Cartesia, ElevenLabs, Google, etc.) or strips
// unsupported tags cleanly.
type ExpressionAdapter struct {
	Capabilities      ExpressionCapabilities
	ServiceVocabulary map[string]string
	FormatTag         func(providerTag string) string
}

var universalTagRe = regexp.MustCompile(`<([a-zA-Z0-9_\- ]+)>`)

// NewBaseExpressionAdapter returns a neutral adapter that strips expressive tags
// for models that do not support them.
func NewBaseExpressionAdapter() *ExpressionAdapter {
	return &ExpressionAdapter{}
}

// NewCartesiaExpressionAdapter returns an ExpressionAdapter for Cartesia Sonic models.
func NewCartesiaExpressionAdapter() *ExpressionAdapter {
	return &ExpressionAdapter{
		Capabilities: ExpressionCapabilities{
			Deliveries: []string{"whisper", "excited", "sad", "calm", "angry"},
			Sounds:     []string{"laughter", "sigh", "gasp"},
		},
		ServiceVocabulary: map[string]string{
			"laugh":   "laughter",
			"chuckle": "laughter",
			"sigh":    "sigh",
			"whisper": "whisper",
		},
		FormatTag: func(tag string) string { return "[" + tag + "]" },
	}
}

// NewElevenLabsExpressionAdapter returns an ExpressionAdapter for ElevenLabs v3 expressive tags.
func NewElevenLabsExpressionAdapter() *ExpressionAdapter {
	return &ExpressionAdapter{
		Capabilities: ExpressionCapabilities{
			AllowsFreeTextDelivery: true,
			AllowsFreeTextSounds:   true,
		},
		ServiceVocabulary: map[string]string{
			"laugh":   "laughs",
			"sigh":    "sighs",
			"whisper": "whispers",
			"excited": "excited",
		},
		FormatTag: func(tag string) string { return "[" + tag + "]" },
	}
}

// Format translates universal `<tag>` tokens in text to provider markup, spacing
// tags cleanly from surrounding words so word timestamps stay aligned.
func (a *ExpressionAdapter) Format(text string) string {
	if a == nil {
		return text
	}
	res := universalTagRe.ReplaceAllStringFunc(text, func(match string) string {
		raw := strings.ToLower(strings.TrimSpace(match[1 : len(match)-1]))
		if mapped, ok := a.ServiceVocabulary[raw]; ok {
			if a.FormatTag != nil {
				return " " + a.FormatTag(mapped) + " "
			}
			return " " + mapped + " "
		}
		if a.Capabilities.AllowsFreeTextDelivery || a.Capabilities.AllowsFreeTextSounds ||
			slices.Contains(a.Capabilities.Deliveries, raw) || slices.Contains(a.Capabilities.Sounds, raw) {
			if a.FormatTag != nil {
				return " " + a.FormatTag(raw) + " "
			}
			return " " + raw + " "
		}
		return " "
	})
	return strings.Join(strings.Fields(res), " ")
}

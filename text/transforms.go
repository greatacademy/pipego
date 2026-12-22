package text

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// Transform rewrites written LLM text into natural spoken form for TTS synthesis,
// mirroring Pipecat's utils/text/transforms/ suite.
type Transform func(string) string

// ChainTransforms composes multiple Transforms in sequence.
func ChainTransforms(transforms ...Transform) Transform {
	return func(s string) string {
		for _, tr := range transforms {
			if tr != nil {
				s = tr(s)
			}
		}
		return s
	}
}

var (
	mdCodeFenceRe = regexp.MustCompile("(?s)```[a-zA-Z0-9_-]*\\n?(.*?)```")
	mdInlineCode  = regexp.MustCompile("`([^`]+)`")
	mdLinkRe      = regexp.MustCompile(`\[([^\]]+)\]\([^)]+\)`)
	mdBoldItalRe  = regexp.MustCompile(`(\*\*|__|\*|_)(.*?)(\*\*|__|\*|_)`)
	mdHeaderRe    = regexp.MustCompile(`(?m)^\s*#{1,6}\s+`)
	mdBulletRe    = regexp.MustCompile(`(?m)^\s*[-*+]\s+`)

	currencyRe = regexp.MustCompile(`([$€£¥])(\d+(?:,\d{3})*(?:\.\d{1,2})?)`)
	percentRe  = regexp.MustCompile(`(-?\d+(?:\.\d+)?)%`)
	isoDateRe  = regexp.MustCompile(`\b(\d{4})-(\d{2})-(\d{2})\b`)
	usPhoneRe  = regexp.MustCompile(`\b(?:\+?1[-.\s]?)?\(?(\d{3})\)?[-.\s](\d{3})[-.\s](\d{4})\b`)
	emailRe    = regexp.MustCompile(`\b([a-zA-Z0-9._%+-]+)@([a-zA-Z0-9.-]+\.[a-zA-Z]{2,})\b`)
	unitRe     = regexp.MustCompile(`\b(\d+(?:\.\d+)?)\s*(km/h|mph|kg|km|ms|GB|MB|KB|Hz|kHz)\b`)
	intNumRe   = regexp.MustCompile(`\b\d{1,6}\b`)
)

// StripMarkdownTransform removes Markdown formatting (code fences, links, headers, emphasis) for clean TTS reading.
func StripMarkdownTransform(s string) string {
	s = mdCodeFenceRe.ReplaceAllString(s, "$1")
	s = mdInlineCode.ReplaceAllString(s, "$1")
	s = mdLinkRe.ReplaceAllString(s, "$1")
	s = mdHeaderRe.ReplaceAllString(s, "")
	s = mdBulletRe.ReplaceAllString(s, "")
	for range 2 {
		s = mdBoldItalRe.ReplaceAllString(s, "$2")
	}
	return s
}

// CurrencyTransform expands currency amounts such as "$42.50" into "42 dollars and 50 cents".
func CurrencyTransform(s string) string {
	type unitPair struct{ main, sub, mainSing, subSing string }
	units := map[string]unitPair{
		"$": {"dollars", "cents", "dollar", "cent"},
		"€": {"euros", "cents", "euro", "cent"},
		"£": {"pounds", "pence", "pound", "penny"},
		"¥": {"yen", "", "yen", ""},
	}
	return currencyRe.ReplaceAllStringFunc(s, func(m string) string {
		parts := currencyRe.FindStringSubmatch(m)
		if len(parts) != 3 {
			return m
		}
		u, ok := units[parts[1]]
		if !ok {
			return m
		}
		clean := strings.ReplaceAll(parts[2], ",", "")
		dot := strings.SplitN(clean, ".", 2)
		whole, err := strconv.Atoi(dot[0])
		if err != nil {
			return m
		}
		mWord := u.main
		if whole == 1 {
			mWord = u.mainSing
		}
		if len(dot) == 2 && u.sub != "" {
			centsStr := dot[1]
			if len(centsStr) == 1 {
				centsStr += "0"
			}
			cents, cErr := strconv.Atoi(centsStr)
			if cErr == nil && cents > 0 {
				sWord := u.sub
				if cents == 1 {
					sWord = u.subSing
				}
				return fmt.Sprintf("%d %s and %d %s", whole, mWord, cents, sWord)
			}
		}
		return fmt.Sprintf("%d %s", whole, mWord)
	})
}

// PercentageTransform expands "98.5%" into "98.5 percent".
func PercentageTransform(s string) string {
	return percentRe.ReplaceAllString(s, "$1 percent")
}

var monthNames = [13]string{
	"", "January", "February", "March", "April", "May", "June",
	"July", "August", "September", "October", "November", "December",
}

// DateTransform expands ISO dates ("2026-12-22") into spoken English ("December 22, 2026").
func DateTransform(s string) string {
	return isoDateRe.ReplaceAllStringFunc(s, func(m string) string {
		p := isoDateRe.FindStringSubmatch(m)
		if len(p) != 4 {
			return m
		}
		mon, err1 := strconv.Atoi(p[2])
		day, err2 := strconv.Atoi(p[3])
		if err1 != nil || err2 != nil || mon < 1 || mon > 12 || day < 1 || day > 31 {
			return m
		}
		return fmt.Sprintf("%s %d, %s", monthNames[mon], day, p[1])
	})
}

var digitWords = [10]string{"zero", "one", "two", "three", "four", "five", "six", "seven", "eight", "nine"}

func spellDigits(digits string) string {
	out := make([]string, 0, len(digits))
	for _, r := range digits {
		if r >= '0' && r <= '9' {
			out = append(out, digitWords[r-'0'])
		}
	}
	return strings.Join(out, " ")
}

// PhoneTransform expands North American phone numbers ("(415) 555-0192") into digit-by-digit speech.
func PhoneTransform(s string) string {
	return usPhoneRe.ReplaceAllStringFunc(s, func(m string) string {
		p := usPhoneRe.FindStringSubmatch(m)
		if len(p) != 4 {
			return m
		}
		return fmt.Sprintf("%s, %s, %s", spellDigits(p[1]), spellDigits(p[2]), spellDigits(p[3]))
	})
}

// EmailTransform expands email addresses ("dev@pipego.ai") into "dev at pipego dot ai".
func EmailTransform(s string) string {
	return emailRe.ReplaceAllStringFunc(s, func(m string) string {
		p := emailRe.FindStringSubmatch(m)
		if len(p) != 3 {
			return m
		}
		local := strings.ReplaceAll(p[1], ".", " dot ")
		domain := strings.ReplaceAll(p[2], ".", " dot ")
		return local + " at " + domain
	})
}

var unitExpansions = map[string]string{
	"km/h": "kilometers per hour",
	"mph":  "miles per hour",
	"kg":   "kilograms",
	"km":   "kilometers",
	"ms":   "milliseconds",
	"GB":   "gigabytes",
	"MB":   "megabytes",
	"KB":   "kilobytes",
	"Hz":   "hertz",
	"kHz":  "kilohertz",
}

// UnitsTransform expands common measurement abbreviations ("20ms", "16kHz") into spoken units.
func UnitsTransform(s string) string {
	return unitRe.ReplaceAllStringFunc(s, func(m string) string {
		p := unitRe.FindStringSubmatch(m)
		if len(p) != 3 {
			return m
		}
		if full, ok := unitExpansions[p[2]]; ok {
			return p[1] + " " + full
		}
		return m
	})
}

// AcronymsTransform spells out specified uppercase acronyms letter-by-letter (e.g. "API" -> "A P I").
func AcronymsTransform(acronyms ...string) Transform {
	set := make(map[string]string, len(acronyms))
	for _, a := range acronyms {
		trimmed := strings.TrimSpace(a)
		if trimmed == "" {
			continue
		}
		letters := strings.Split(trimmed, "")
		set[trimmed] = strings.Join(letters, " ")
	}
	return func(s string) string {
		for k, v := range set {
			s = strings.ReplaceAll(s, k, v)
		}
		return s
	}
}

// PronunciationsTransform substitutes custom phonetic/pronunciation overrides (case-insensitive word boundaries).
func PronunciationsTransform(dict map[string]string) Transform {
	type rule struct {
		re   *regexp.Regexp
		repl string
	}
	rules := make([]rule, 0, len(dict))
	for word, phon := range dict {
		if word == "" {
			continue
		}
		re, err := regexp.Compile(`(?i)\b` + regexp.QuoteMeta(word) + `\b`)
		if err == nil {
			rules = append(rules, rule{re: re, repl: phon})
		}
	}
	return func(s string) string {
		for _, r := range rules {
			s = r.re.ReplaceAllString(s, r.repl)
		}
		return s
	}
}

// ReplacementsTransform performs exact ordered substring replacements.
func ReplacementsTransform(pairs ...[2]string) Transform {
	return func(s string) string {
		for _, p := range pairs {
			if p[0] != "" {
				s = strings.ReplaceAll(s, p[0], p[1])
			}
		}
		return s
	}
}

var (
	onesWords = []string{
		"zero", "one", "two", "three", "four", "five", "six", "seven", "eight", "nine",
		"ten", "eleven", "twelve", "thirteen", "fourteen", "fifteen", "sixteen", "seventeen", "eighteen", "nineteen",
	}
	tensWords = []string{"", "", "twenty", "thirty", "forty", "fifty", "sixty", "seventy", "eighty", "ninety"}
)

// IntToEnglishWords converts a non-negative integer (< 1,000,000) into English words.
func IntToEnglishWords(n int) string {
	if n < 0 {
		return "minus " + IntToEnglishWords(-n)
	}
	if n < 20 {
		return onesWords[n]
	}
	if n < 100 {
		if n%10 == 0 {
			return tensWords[n/10]
		}
		return tensWords[n/10] + "-" + onesWords[n%10]
	}
	if n < 1000 {
		if n%100 == 0 {
			return onesWords[n/100] + " hundred"
		}
		return onesWords[n/100] + " hundred " + IntToEnglishWords(n%100)
	}
	if n < 1000000 {
		if n%1000 == 0 {
			return IntToEnglishWords(n/1000) + " thousand"
		}
		return IntToEnglishWords(n/1000) + " thousand " + IntToEnglishWords(n%1000)
	}
	return strconv.Itoa(n)
}

// NumbersTransform expands standalone cardinal numbers (< 1,000,000) into spoken English words.
func NumbersTransform(s string) string {
	return intNumRe.ReplaceAllStringFunc(s, func(m string) string {
		n, err := strconv.Atoi(m)
		if err != nil {
			return m
		}
		return IntToEnglishWords(n)
	})
}

// DefaultVoiceFormatter returns Pipecat's standard spoken-text normalization pipeline:
// Markdown stripping -> Date -> Phone -> Email -> Currency -> Percentage -> Units -> whitespace cleanup.
func DefaultVoiceFormatter() Transform {
	chain := ChainTransforms(
		StripMarkdownTransform,
		DateTransform,
		PhoneTransform,
		EmailTransform,
		CurrencyTransform,
		PercentageTransform,
		UnitsTransform,
	)
	return func(s string) string {
		return strings.Join(strings.Fields(chain(s)), " ")
	}
}

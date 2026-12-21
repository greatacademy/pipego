// Example expressive-tts demonstrates universal expressive tag translation
// combined with BaseTTSService streaming sentence aggregation.
package main

import (
	"context"
	"log/slog"

	"github.com/greatacademy/pipego/libs/llm"
)

func formatExpressiveUtterance(raw string) string {
	adapter := llm.NewCartesiaExpressionAdapter()
	return adapter.Format(raw)
}

func main() {
	formatted := formatExpressiveUtterance("Oh, that is hilarious <laugh> tell me more!")
	slog.Info("formatted expressive TTS text", "text", formatted)
	_ = context.Background()
}

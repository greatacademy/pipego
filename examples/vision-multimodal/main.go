// Example vision-multimodal demonstrates building a multimodal llm.Context
// containing text and base64 image parts for vision-capable LLMs.
package main

import (
	"encoding/base64"
	"log/slog"

	"github.com/greatacademy/pipego/libs/llm"
	"github.com/greatacademy/pipego/libs/providers/openai"
)

func buildVisionContext(prompt string, jpegBytes []byte) *llm.Context {
	return llm.NewContext(
		llm.Message{Role: llm.RoleSystem, Content: "Describe images concisely."},
		llm.Message{
			Role: llm.RoleUser,
			Parts: []llm.ContentPart{
				{Type: "text", Text: prompt},
				{Type: "image_base64", MIMEType: "image/jpeg", Data: base64.StdEncoding.EncodeToString(jpegBytes)},
			},
		},
	)
}

func main() {
	lctx := buildVisionContext("What is in this frame?", []byte{0xFF, 0xD8, 0xFF})
	_ = openai.NewLLMService(openai.LLMConfig{Model: "gpt-4o"})
	slog.Info("built multimodal vision context", "messages", len(lctx.Messages()))
}

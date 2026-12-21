package openaicompat

import "github.com/greatacademy/pipego/libs/providers/openai"

// Provider presets for OpenAI-compatible chat completion APIs.
const (
	BaseURLGroq       = "https://api.groq.com/openai/v1"
	BaseURLDeepSeek   = "https://api.deepseek.com/v1"
	BaseURLOllama     = "http://127.0.0.1:11434/v1"
	BaseURLOpenRouter = "https://openrouter.ai/api/v1"
	BaseURLXAI        = "https://api.x.ai/v1"
	BaseURLMistral    = "https://api.mistral.ai/v1"
	BaseURLTogether   = "https://api.together.xyz/v1"
	BaseURLCerebras   = "https://api.cerebras.ai/v1"
	BaseURLFireworks  = "https://api.fireworks.ai/inference/v1"
	BaseURLQwen       = "https://dashscope.aliyuncs.com/compatible-mode/v1"
)

func withDefaults(cfg openai.LLMConfig, defaultURL, defaultModel string) *openai.LLMService {
	if cfg.BaseURL == "" {
		cfg.BaseURL = defaultURL
	}
	if cfg.Model == "" {
		cfg.Model = defaultModel
	}
	return openai.NewLLMService(cfg)
}

// NewGroq creates an LLMService targeting Groq Cloud.
func NewGroq(cfg openai.LLMConfig) *openai.LLMService {
	return withDefaults(cfg, BaseURLGroq, "llama-3.3-70b-versatile")
}

// NewDeepSeek creates an LLMService targeting DeepSeek API.
func NewDeepSeek(cfg openai.LLMConfig) *openai.LLMService {
	return withDefaults(cfg, BaseURLDeepSeek, "deepseek-chat")
}

// NewOllama creates an LLMService targeting a local Ollama server.
func NewOllama(cfg openai.LLMConfig) *openai.LLMService {
	return withDefaults(cfg, BaseURLOllama, "llama3.2")
}

// NewOpenRouter creates an LLMService targeting OpenRouter.
func NewOpenRouter(cfg openai.LLMConfig) *openai.LLMService {
	return withDefaults(cfg, BaseURLOpenRouter, "openai/gpt-4o-mini")
}

// NewXAI creates an LLMService targeting xAI (Grok).
func NewXAI(cfg openai.LLMConfig) *openai.LLMService {
	return withDefaults(cfg, BaseURLXAI, "grok-3-mini")
}

// NewMistral creates an LLMService targeting Mistral AI.
func NewMistral(cfg openai.LLMConfig) *openai.LLMService {
	return withDefaults(cfg, BaseURLMistral, "mistral-small-latest")
}

// NewTogether creates an LLMService targeting Together AI.
func NewTogether(cfg openai.LLMConfig) *openai.LLMService {
	return withDefaults(cfg, BaseURLTogether, "meta-llama/Llama-3.3-70B-Instruct-Turbo")
}

// NewCerebras creates an LLMService targeting Cerebras Inference.
func NewCerebras(cfg openai.LLMConfig) *openai.LLMService {
	return withDefaults(cfg, BaseURLCerebras, "llama-3.3-70b")
}

// NewFireworks creates an LLMService targeting Fireworks AI.
func NewFireworks(cfg openai.LLMConfig) *openai.LLMService {
	return withDefaults(cfg, BaseURLFireworks, "accounts/fireworks/models/llama-v3p3-70b-instruct")
}

// NewQwen creates an LLMService targeting Alibaba DashScope Qwen.
func NewQwen(cfg openai.LLMConfig) *openai.LLMService {
	return withDefaults(cfg, BaseURLQwen, "qwen-plus")
}

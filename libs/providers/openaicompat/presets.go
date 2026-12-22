package openaicompat

import "github.com/greatacademy/pipego/libs/providers/openai"

// Provider presets for OpenAI-compatible chat completion and Whisper STT APIs.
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
	BaseURLSambaNova  = "https://api.sambanova.ai/v1"
	BaseURLPerplexity = "https://api.perplexity.ai"
	BaseURLNebius     = "https://api.studio.nebius.ai/v1"
	BaseURLNovita     = "https://api.novita.ai/v3/openai"
	BaseURLBaseten    = "https://inference.baseten.co/v1"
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

// NewGroqWhisperSTT creates a fast Whisper STT service targeting Groq Cloud's /audio/transcriptions endpoint.
func NewGroqWhisperSTT(cfg openai.WhisperSTTConfig) *openai.WhisperSTTService {
	if cfg.BaseURL == "" {
		cfg.BaseURL = BaseURLGroq
	}
	if cfg.Model == "" {
		cfg.Model = "whisper-large-v3-turbo"
	}
	return openai.NewWhisperSTTService(cfg)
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

// NewSambaNova creates an LLMService targeting SambaNova Cloud.
func NewSambaNova(cfg openai.LLMConfig) *openai.LLMService {
	return withDefaults(cfg, BaseURLSambaNova, "Meta-Llama-3.3-70B-Instruct")
}

// NewPerplexity creates an LLMService targeting Perplexity Sonar API.
func NewPerplexity(cfg openai.LLMConfig) *openai.LLMService {
	return withDefaults(cfg, BaseURLPerplexity, "sonar-pro")
}

// NewNebius creates an LLMService targeting Nebius AI Studio.
func NewNebius(cfg openai.LLMConfig) *openai.LLMService {
	return withDefaults(cfg, BaseURLNebius, "meta-llama/Llama-3.3-70B-Instruct")
}

// NewNovita creates an LLMService targeting Novita AI.
func NewNovita(cfg openai.LLMConfig) *openai.LLMService {
	return withDefaults(cfg, BaseURLNovita, "meta-llama/llama-3.3-70b-instruct")
}

// NewBaseten creates an LLMService targeting Baseten Model APIs.
func NewBaseten(cfg openai.LLMConfig) *openai.LLMService {
	return withDefaults(cfg, BaseURLBaseten, "deepseek-ai/DeepSeek-V3")
}

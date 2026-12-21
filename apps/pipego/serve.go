package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"
	"gopkg.in/yaml.v3"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/llm"
	"github.com/greatacademy/pipego/libs/pipeline"
	"github.com/greatacademy/pipego/libs/providers/anthropic"
	"github.com/greatacademy/pipego/libs/providers/assemblyai"
	"github.com/greatacademy/pipego/libs/providers/azure"
	"github.com/greatacademy/pipego/libs/providers/cartesia"
	"github.com/greatacademy/pipego/libs/providers/deepgram"
	"github.com/greatacademy/pipego/libs/providers/elevenlabs"
	"github.com/greatacademy/pipego/libs/providers/google"
	"github.com/greatacademy/pipego/libs/providers/openai"
	"github.com/greatacademy/pipego/libs/providers/openaicompat"
	"github.com/greatacademy/pipego/libs/rtvi"
	wstransport "github.com/greatacademy/pipego/libs/transports/websocket"
)

// BotConfig defines a declarative YAML configuration for `pipego serve`.
type BotConfig struct {
	Addr         string `yaml:"addr"`
	Transport    string `yaml:"transport"` // websocket (default), twilio, telnyx, plivo, vonage, genesys, exotel, jambonz, amazon_connect
	STT          string `yaml:"stt"`       // none (default), deepgram, assemblyai
	LLM          string `yaml:"llm"`       // echo (default), openai, anthropic, google, groq, deepseek, ollama, openrouter, xai, mistral, qwen
	TTS          string `yaml:"tts"`       // none (default), openai, deepgram, cartesia, elevenlabs, azure
	Model        string `yaml:"model"`
	Voice        string `yaml:"voice"`
	SystemPrompt string `yaml:"system_prompt"`
}

// LoadBotConfig loads a BotConfig from YAML path and applies defaults.
func LoadBotConfig(path string) (BotConfig, error) {
	cfg := BotConfig{
		Addr:         ":7860",
		Transport:    "websocket",
		STT:          "none",
		LLM:          "echo",
		TTS:          "none",
		SystemPrompt: "You are a helpful, concise voice assistant.",
	}
	if path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return cfg, fmt.Errorf("read bot config %q: %w", path, err)
		}
		if err := yaml.Unmarshal(raw, &cfg); err != nil {
			return cfg, fmt.Errorf("parse bot config %q: %w", path, err)
		}
	}
	if cfg.Addr == "" {
		cfg.Addr = ":7860"
	}
	if cfg.Transport == "" {
		cfg.Transport = "websocket"
	}
	if cfg.LLM == "" {
		cfg.LLM = "echo"
	}
	return cfg, nil
}

func buildSerializer(name string) (wstransport.FrameSerializer, error) {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "", "websocket", "rtvi":
		return wstransport.RTVISerializer{SampleRate: 16000}, nil
	case "json":
		return wstransport.JSONSerializer{SampleRate: 16000}, nil
	case "twilio":
		return &wstransport.TwilioSerializer{InputSampleRate: 16000}, nil
	case "telnyx":
		return &wstransport.TelnyxSerializer{InputSampleRate: 16000}, nil
	case "plivo":
		return &wstransport.PlivoSerializer{InputSampleRate: 16000}, nil
	case "vonage":
		return wstransport.VonageSerializer{SampleRate: 16000}, nil
	case "genesys":
		return wstransport.GenesysSerializer{InputSampleRate: 16000}, nil
	case "exotel":
		return wstransport.ExotelSerializer{InputSampleRate: 16000}, nil
	case "jambonz":
		return wstransport.JambonzSerializer{SampleRate: 16000}, nil
	case "amazon_connect":
		return wstransport.AmazonConnectSerializer{InputSampleRate: 16000}, nil
	default:
		return nil, fmt.Errorf("unsupported transport %q", name)
	}
}

func buildSTT(cfg BotConfig) (pipeline.Processor, error) {
	switch strings.ToLower(strings.TrimSpace(cfg.STT)) {
	case "", "none":
		return nil, nil
	case "deepgram":
		return deepgram.NewSTTService(deepgram.STTConfig{APIKey: os.Getenv("DEEPGRAM_API_KEY")}), nil
	case "assemblyai":
		return assemblyai.NewSTTService(assemblyai.STTConfig{APIKey: os.Getenv("ASSEMBLYAI_API_KEY")}), nil
	default:
		return nil, fmt.Errorf("unsupported stt provider %q", cfg.STT)
	}
}

func buildLLM(cfg BotConfig) (pipeline.Processor, error) {
	switch strings.ToLower(strings.TrimSpace(cfg.LLM)) {
	case "", "echo":
		return pipeline.FuncProcessor("EchoLLM", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
			if dir == pipeline.Downstream {
				switch v := f.(type) {
				case *llm.ContextFrame:
					msgs := v.Context.Messages()
					last := ""
					for i := len(msgs) - 1; i >= 0; i-- {
						if msgs[i].Role == llm.RoleUser {
							last = msgs[i].Content
							break
						}
					}
					_ = bp.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), pipeline.Downstream)
					_ = bp.PushFrame(ctx, frames.NewLLMTextFrame("Ack: "+strings.TrimSpace(last)), pipeline.Downstream)
					return bp.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), pipeline.Downstream)
				case *frames.TranscriptionFrame:
					_ = bp.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), pipeline.Downstream)
					_ = bp.PushFrame(ctx, frames.NewLLMTextFrame("Ack: "+strings.TrimSpace(v.Text)), pipeline.Downstream)
					return bp.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), pipeline.Downstream)
				}
			}
			return bp.PushFrame(ctx, f, dir)
		}), nil
	case "openai":
		return openai.NewLLMService(openai.LLMConfig{APIKey: os.Getenv("OPENAI_API_KEY"), Model: cfg.Model}), nil
	case "anthropic":
		return anthropic.NewLLMService(anthropic.Config{APIKey: os.Getenv("ANTHROPIC_API_KEY"), Model: cfg.Model}), nil
	case "google", "gemini":
		return google.NewLLMService(google.Config{APIKey: os.Getenv("GEMINI_API_KEY"), Model: cfg.Model}), nil
	case "groq":
		return openaicompat.NewGroq(openai.LLMConfig{APIKey: os.Getenv("GROQ_API_KEY"), Model: cfg.Model}), nil
	case "deepseek":
		return openaicompat.NewDeepSeek(openai.LLMConfig{APIKey: os.Getenv("DEEPSEEK_API_KEY"), Model: cfg.Model}), nil
	case "ollama":
		return openaicompat.NewOllama(openai.LLMConfig{Model: cfg.Model}), nil
	case "openrouter":
		return openaicompat.NewOpenRouter(openai.LLMConfig{APIKey: os.Getenv("OPENROUTER_API_KEY"), Model: cfg.Model}), nil
	case "xai", "grok":
		return openaicompat.NewXAI(openai.LLMConfig{APIKey: os.Getenv("XAI_API_KEY"), Model: cfg.Model}), nil
	case "mistral":
		return openaicompat.NewMistral(openai.LLMConfig{APIKey: os.Getenv("MISTRAL_API_KEY"), Model: cfg.Model}), nil
	case "qwen":
		return openaicompat.NewQwen(openai.LLMConfig{APIKey: os.Getenv("DASHSCOPE_API_KEY"), Model: cfg.Model}), nil
	default:
		return nil, fmt.Errorf("unsupported llm provider %q", cfg.LLM)
	}
}

func buildTTS(cfg BotConfig) (pipeline.Processor, error) {
	switch strings.ToLower(strings.TrimSpace(cfg.TTS)) {
	case "", "none":
		return nil, nil
	case "openai":
		return openai.NewTTSService(openai.TTSConfig{APIKey: os.Getenv("OPENAI_API_KEY"), Voice: cfg.Voice}), nil
	case "deepgram":
		return deepgram.NewTTSService(deepgram.TTSConfig{APIKey: os.Getenv("DEEPGRAM_API_KEY"), Model: cfg.Voice}), nil
	case "cartesia":
		return cartesia.NewTTSService(cartesia.TTSConfig{APIKey: os.Getenv("CARTESIA_API_KEY"), VoiceID: cfg.Voice}), nil
	case "elevenlabs":
		return elevenlabs.NewTTSService(elevenlabs.TTSConfig{APIKey: os.Getenv("ELEVENLABS_API_KEY"), VoiceID: cfg.Voice}), nil
	case "azure":
		return azure.NewTTSService(azure.TTSConfig{APIKey: os.Getenv("AZURE_SPEECH_KEY"), Region: os.Getenv("AZURE_SPEECH_REGION"), Voice: cfg.Voice}), nil
	default:
		return nil, fmt.Errorf("unsupported tts provider %q", cfg.TTS)
	}
}

// NewServeHandler builds an HTTP ServeMux exposing /healthz and /ws for cfg.
func NewServeHandler(cfg BotConfig) (http.Handler, error) {
	if _, err := buildSerializer(cfg.Transport); err != nil {
		return nil, err
	}
	if _, err := buildSTT(cfg); err != nil {
		return nil, err
	}
	if _, err := buildLLM(cfg); err != nil {
		return nil, err
	}
	if _, err := buildTTS(cfg); err != nil {
		return nil, err
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":    "ok",
			"version":   version,
			"transport": cfg.Transport,
			"llm":       cfg.LLM,
		})
	})

	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		ser, err := buildSerializer(cfg.Transport)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		tr, err := wstransport.Accept(w, r, ser, nil)
		if err != nil {
			slog.Warn("websocket accept failed", "error", err)
			return
		}
		defer func() { _ = tr.Close(1000, "session ended") }()

		rtviProc := rtvi.NewProcessor(nil)
		var procs []pipeline.Processor
		procs = append(procs, tr.Input(), rtviProc)

		if sttProc, err := buildSTT(cfg); err == nil && sttProc != nil {
			procs = append(procs, sttProc)
		}

		lctx := llm.NewContext(llm.Message{Role: llm.RoleSystem, Content: cfg.SystemPrompt})
		llmProc, err := buildLLM(cfg)
		if err != nil {
			slog.Error("build llm failed", "error", err)
			return
		}
		if strings.ToLower(strings.TrimSpace(cfg.LLM)) != "echo" {
			userAgg := llm.NewUserAggregator(lctx)
			asstAgg := llm.NewAssistantAggregator(lctx)
			procs = append(procs, userAgg, llmProc, asstAgg)
		} else {
			procs = append(procs, llmProc)
		}

		if ttsProc, err := buildTTS(cfg); err == nil && ttsProc != nil {
			procs = append(procs, ttsProc)
		}
		procs = append(procs, tr.Output())

		p := pipeline.New(procs...)
		obs := rtvi.NewObserver(func(m rtvi.Message) {
			_ = p.QueueFrame(r.Context(), frames.NewTransportMessageUrgentFrame(m), pipeline.Downstream)
		})
		p.SetObservers([]pipeline.Observer{obs})

		if err := p.Start(r.Context()); err != nil {
			slog.Error("pipeline start failed", "error", err)
			return
		}
		_ = p.QueueFrame(r.Context(), frames.NewStartFrame(), pipeline.Downstream)

		select {
		case <-p.Done():
		case <-r.Context().Done():
		}
		_ = p.Stop(context.Background())
	})

	return mux, nil
}

func newServeCmd() *cobra.Command {
	var configPath string
	var addr string
	var transport string
	var llmProvider string

	cmd := &cobra.Command{
		Use:   "serve",
		Short: "Start a config-driven PipeGo voice/RTVI server (/ws and /healthz)",
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := LoadBotConfig(configPath)
			if err != nil {
				return err
			}
			if addr != "" {
				cfg.Addr = addr
			}
			if transport != "" {
				cfg.Transport = transport
			}
			if llmProvider != "" {
				cfg.LLM = llmProvider
			}

			handler, err := NewServeHandler(cfg)
			if err != nil {
				return err
			}

			srv := &http.Server{
				Addr:              cfg.Addr,
				Handler:           handler,
				ReadHeaderTimeout: 10 * time.Second,
			}

			ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
			defer stop()

			go func() {
				<-ctx.Done()
				shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_ = srv.Shutdown(shutCtx)
			}()

			slog.Info("starting pipego server", "addr", cfg.Addr, "transport", cfg.Transport, "llm", cfg.LLM)
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				return err
			}
			return nil
		},
	}

	cmd.Flags().StringVarP(&configPath, "config", "c", "", "Path to bot YAML configuration file")
	cmd.Flags().StringVar(&addr, "addr", "", "Listen address (default :7860)")
	cmd.Flags().StringVar(&transport, "transport", "", "Transport serializer (websocket, twilio, telnyx, plivo, vonage, genesys, exotel, jambonz, amazon_connect)")
	cmd.Flags().StringVar(&llmProvider, "llm", "", "LLM provider (echo, openai, anthropic, google, groq, deepseek, ollama, openrouter, xai, mistral, qwen)")
	return cmd
}

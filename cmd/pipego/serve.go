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
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/greatacademy/pipego/audio"
	"github.com/greatacademy/pipego/dsp"
	"github.com/greatacademy/pipego/eval"
	"github.com/greatacademy/pipego/frames"
	"github.com/greatacademy/pipego/harness"
	"github.com/greatacademy/pipego/llm"
	"github.com/greatacademy/pipego/pipeline"
	"github.com/greatacademy/pipego/providers/anthropic"
	"github.com/greatacademy/pipego/providers/assemblyai"
	awsprov "github.com/greatacademy/pipego/providers/aws"
	"github.com/greatacademy/pipego/providers/azure"
	"github.com/greatacademy/pipego/providers/cartesia"
	"github.com/greatacademy/pipego/providers/deepgram"
	"github.com/greatacademy/pipego/providers/elevenlabs"
	"github.com/greatacademy/pipego/providers/google"
	"github.com/greatacademy/pipego/providers/openai"
	"github.com/greatacademy/pipego/providers/openaicompat"
	"github.com/greatacademy/pipego/providers/speechextra"
	"github.com/greatacademy/pipego/rtvi"
	"github.com/greatacademy/pipego/smartturn"
	localtransport "github.com/greatacademy/pipego/transports/local"
	siptransport "github.com/greatacademy/pipego/transports/sip"
	webrtctransport "github.com/greatacademy/pipego/transports/webrtc"
	wstransport "github.com/greatacademy/pipego/transports/websocket"
	"github.com/greatacademy/pipego/turns"
	"github.com/greatacademy/pipego/worker"
)

func buildSerializer(name string) (wstransport.FrameSerializer, error) {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "", "websocket", "rtvi", "webrtc", "sip", "local":
		return wstransport.RTVISerializer{SampleRate: 16000}, nil
	case "protobuf", "pipecat-ws":
		return wstransport.ProtobufSerializer{SampleRate: 16000}, nil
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

func awsCredentialsFromEnv() awsprov.Credentials {
	region := os.Getenv("AWS_REGION")
	if region == "" {
		region = os.Getenv("AWS_DEFAULT_REGION")
	}
	return awsprov.Credentials{
		AccessKeyID:     os.Getenv("AWS_ACCESS_KEY_ID"),
		SecretAccessKey: os.Getenv("AWS_SECRET_ACCESS_KEY"),
		SessionToken:    os.Getenv("AWS_SESSION_TOKEN"),
		Region:          region,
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
	case "azure":
		return azure.NewSTTService(azure.STTConfig{APIKey: os.Getenv("AZURE_SPEECH_KEY"), Region: os.Getenv("AZURE_SPEECH_REGION")}), nil
	case "openai", "whisper":
		return openai.NewWhisperSTTService(openai.WhisperSTTConfig{APIKey: os.Getenv("OPENAI_API_KEY")}), nil
	case "groq":
		return openaicompat.NewGroqWhisperSTT(openai.WhisperSTTConfig{APIKey: os.Getenv("GROQ_API_KEY")}), nil
	case "aws", "transcribe":
		return awsprov.NewTranscribeSTT(awsprov.TranscribeConfig{Credentials: awsCredentialsFromEnv()}), nil
	case "gladia":
		return speechextra.NewGladiaSTT(os.Getenv("GLADIA_API_KEY"), "en", nil), nil
	case "soniox":
		return speechextra.NewSonioxSTT(os.Getenv("SONIOX_API_KEY"), "", "en", nil), nil
	case "speechmatics":
		return speechextra.NewSpeechmaticsSTT(os.Getenv("SPEECHMATICS_API_KEY"), "en", nil), nil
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
	case "openai-responses", "responses":
		return openai.NewResponsesLLMService(openai.ResponsesConfig{
			APIKey:         os.Getenv("OPENAI_API_KEY"),
			Model:          cfg.Model,
			ChainResponses: true,
		}), nil
	case "anthropic":
		return anthropic.NewLLMService(anthropic.Config{APIKey: os.Getenv("ANTHROPIC_API_KEY"), Model: cfg.Model}), nil
	case "google", "gemini":
		return google.NewLLMService(google.Config{APIKey: os.Getenv("GEMINI_API_KEY"), Model: cfg.Model}), nil
	case "aws", "bedrock":
		return awsprov.NewBedrockLLM(awsprov.BedrockConfig{Credentials: awsCredentialsFromEnv(), ModelID: cfg.Model}), nil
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
	case "together":
		return openaicompat.NewTogether(openai.LLMConfig{APIKey: os.Getenv("TOGETHER_API_KEY"), Model: cfg.Model}), nil
	case "cerebras":
		return openaicompat.NewCerebras(openai.LLMConfig{APIKey: os.Getenv("CEREBRAS_API_KEY"), Model: cfg.Model}), nil
	case "fireworks":
		return openaicompat.NewFireworks(openai.LLMConfig{APIKey: os.Getenv("FIREWORKS_API_KEY"), Model: cfg.Model}), nil
	case "sambanova":
		return openaicompat.NewSambaNova(openai.LLMConfig{APIKey: os.Getenv("SAMBANOVA_API_KEY"), Model: cfg.Model}), nil
	case "perplexity":
		return openaicompat.NewPerplexity(openai.LLMConfig{APIKey: os.Getenv("PERPLEXITY_API_KEY"), Model: cfg.Model}), nil
	case "nebius":
		return openaicompat.NewNebius(openai.LLMConfig{APIKey: os.Getenv("NEBIUS_API_KEY"), Model: cfg.Model}), nil
	case "novita":
		return openaicompat.NewNovita(openai.LLMConfig{APIKey: os.Getenv("NOVITA_API_KEY"), Model: cfg.Model}), nil
	case "baseten":
		return openaicompat.NewBaseten(openai.LLMConfig{APIKey: os.Getenv("BASETEN_API_KEY"), Model: cfg.Model}), nil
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
	case "aws", "polly":
		return awsprov.NewPollyTTS(awsprov.PollyConfig{Credentials: awsCredentialsFromEnv(), VoiceID: cfg.Voice}), nil
	case "fish":
		return speechextra.NewFishTTS(os.Getenv("FISH_API_KEY"), cfg.Voice, nil), nil
	case "minimax":
		return speechextra.NewMiniMaxTTS(os.Getenv("MINIMAX_API_KEY"), cfg.Voice, "", nil), nil
	case "rime":
		return speechextra.NewRimeTTS(os.Getenv("RIME_API_KEY"), cfg.Voice, "", nil), nil
	default:
		return nil, fmt.Errorf("unsupported tts provider %q", cfg.TTS)
	}
}

// buildTurnController constructs a Silero VAD + optional SmartTurn v3.2 TurnController when enabled.
func buildTurnController(ctx context.Context, cfg BotConfig) (pipeline.Processor, func(), error) {
	if !cfg.VADEnabled && !cfg.SmartTurnEnabled {
		return nil, func() {}, nil
	}
	var cleanups []func()
	cleanup := func() {
		for i := len(cleanups) - 1; i >= 0; i-- {
			cleanups[i]()
		}
	}

	var analyzer audio.VADAnalyzer = audio.EnergyVAD{Threshold: 0.02}
	if dspRT, err := dsp.NewRuntime(ctx); err == nil {
		cleanups = append(cleanups, func() { _ = dspRT.Close(context.Background()) })
		if sess, sErr := dspRT.NewSession(ctx); sErr == nil {
			cleanups = append(cleanups, func() { _ = sess.Close(context.Background()) })
			if sess.InitSileroVAD(ctx) == nil {
				analyzer = sess
			}
		}
	}

	params := audio.DefaultVADParams()
	if cfg.VADStopSecs > 0 {
		params.StopSecs = cfg.VADStopSecs
	}
	vad := audio.NewVADController(analyzer, params)

	var opts []turns.ControllerOption
	if cfg.SmartTurnEnabled {
		thresh := cfg.SmartTurnThreshold
		if thresh <= 0 {
			thresh = 0.5
		}
		if stRT, err := smartturn.NewNativeRuntime(cfg.Home.SmartTurnOptions(true)...); err == nil {
			cleanups = append(cleanups, func() { _ = stRT.Close() })
			if stAnalyzer, aErr := stRT.NewAnalyzer(thresh, nil); aErr == nil {
				cleanups = append(cleanups, func() { _ = stAnalyzer.Close() })
				opts = append(opts, turns.WithTurnAnalyzer(stAnalyzer))
			}
		}
	}
	return turns.NewTurnController(vad, opts...), cleanup, nil
}

func buildRealtime(cfg BotConfig, lctx *llm.Context) (pipeline.Processor, error) {
	switch strings.ToLower(strings.TrimSpace(cfg.RealtimeProvider)) {
	case "", "openai":
		return openai.NewRealtimeService(openai.RealtimeConfig{
			APIKey:       os.Getenv("OPENAI_API_KEY"),
			Model:        cfg.Model,
			Voice:        cfg.Voice,
			Instructions: cfg.SystemPrompt,
			Context:      lctx,
		}), nil
	case "google", "gemini":
		return google.NewLiveService(google.LiveConfig{
			APIKey:            os.Getenv("GEMINI_API_KEY"),
			Model:             cfg.Model,
			Voice:             cfg.Voice,
			SystemInstruction: cfg.SystemPrompt,
			Context:           lctx,
		}), nil
	case "azure", "azure-voice-live", "voice-live":
		var voice *azure.VoiceLiveVoice
		if cfg.Voice != "" {
			voice = &azure.VoiceLiveVoice{Name: cfg.Voice}
		}
		return azure.NewVoiceLiveService(azure.VoiceLiveConfig{
			Endpoint:     os.Getenv("AZURE_VOICE_LIVE_ENDPOINT"),
			APIKey:       os.Getenv("AZURE_VOICE_LIVE_API_KEY"),
			BearerToken:  os.Getenv("AZURE_VOICE_LIVE_TOKEN"),
			Model:        cfg.Model,
			Voice:        voice,
			Instructions: cfg.SystemPrompt,
			Context:      lctx,
		})
	default:
		return nil, fmt.Errorf("unsupported realtime provider %q", cfg.RealtimeProvider)
	}
}

var sessionSeq atomic.Uint64

// assembleAgentPipeline constructs the full voice agent pipeline between inputProc and outputProc.
func assembleAgentPipeline(
	ctx context.Context,
	cfg BotConfig,
	inputProc pipeline.Processor,
	outputProc pipeline.Processor,
	playedSrc llm.PlayedDurationSource,
	harnessBackend harness.Backend,
) (*pipeline.Pipeline, func(), error) {
	turnProc, cleanupTurn, err := buildTurnController(ctx, cfg)
	if err != nil {
		return nil, func() {}, err
	}

	var cleanups []func()
	cleanups = append(cleanups, cleanupTurn)
	runCleanups := func() {
		for i := len(cleanups) - 1; i >= 0; i-- {
			cleanups[i]()
		}
	}

	rtviProc := rtvi.NewProcessor(nil)
	procs := []pipeline.Processor{inputProc}
	if turnProc != nil {
		procs = append(procs, turnProc)
	}
	if cfg.FalseInterruption {
		if pauser, ok := outputProc.(turns.PlaybackPauser); ok {
			procs = append(procs, turns.NewFalseInterruptionGuard(turns.DefaultInterruptionOptions(), pauser, nil, nil))
		}
	}
	procs = append(procs, rtviProc)

	lctx := llm.NewContext(llm.Message{Role: llm.RoleSystem, Content: cfg.SystemPrompt})
	var p *pipeline.Pipeline

	if harnessBackend != nil {
		sess, hErr := openHarnessSession(ctx, harnessBackend, cfg)
		if hErr != nil {
			runCleanups()
			return nil, func() {}, fmt.Errorf("open harness session: %w", hErr)
		}
		cleanups = append(cleanups, func() { _ = sess.Close() })
		attachHarnessRTVIBridge(rtviProc, sess)

		if sttProc, sErr := buildSTT(cfg); sErr == nil && sttProc != nil {
			procs = append(procs, sttProc)
		}

		if strings.EqualFold(strings.TrimSpace(cfg.HarnessMode), "worker") {
			bgWorker := harness.NewWorker(sess, harness.WorkerConfig{
				Name:               "coding-harness",
				CloseSessionOnStop: true,
			})
			fgCaller := worker.NewBaseWorker("voice-frontend")
			harness.RegisterDelegationTools(lctx, fgCaller, "coding-harness", harness.DelegationOptions{
				Async: true,
				OnUpdate: func(u harness.TaskUpdate) {
					if p != nil {
						msg := harness.ServerMessage(harness.MsgAgentTaskStatus, u)
						_ = p.QueueFrame(context.Background(), frames.NewTransportMessageUrgentFrame(msg), pipeline.Downstream)
					}
				},
				OnComplete: func(res harness.TaskResult, err error) {
					if p == nil {
						return
					}
					summary := res.Reply
					if err != nil {
						summary = "Background task failed: " + err.Error()
					}
					if summary != "" {
						_ = p.QueueFrame(context.Background(), frames.NewTTSSpeakFrame(summary), pipeline.Downstream)
					}
				},
			})

			runner := worker.NewRunner(worker.WithAutoEnd(false))
			runner.AddWorkers(fgCaller, bgWorker)
			runCtx, runCancel := context.WithCancel(ctx)
			runnerDone := make(chan struct{})
			go func() {
				defer close(runnerDone)
				_ = runner.Run(runCtx)
			}()
			cleanups = append(cleanups, func() {
				runCancel()
				<-runnerDone
			})

			llmProc, lErr := buildLLM(cfg)
			if lErr != nil {
				runCleanups()
				return nil, func() {}, lErr
			}
			if strings.ToLower(strings.TrimSpace(cfg.LLM)) != "echo" {
				userAgg := llm.NewUserAggregator(lctx)
				var asstOpts []llm.AssistantAggregatorOption
				if playedSrc != nil {
					asstOpts = append(asstOpts, llm.WithPlayedDurationSource(playedSrc))
				}
				asstAgg := llm.NewAssistantAggregator(lctx, asstOpts...)
				procs = append(procs, userAgg, llmProc, asstAgg)
			} else {
				procs = append(procs, llmProc)
			}
		} else {
			policy, pErr := parseHarnessInterruptPolicy(cfg.HarnessInterruptPolicy)
			if pErr != nil {
				runCleanups()
				return nil, func() {}, pErr
			}
			procs = append(procs, harness.NewProcessor(sess, harness.ProcessorConfig{
				InterruptPolicy:    policy,
				CloseSessionOnStop: true,
			}))
		}

		if ttsProc, tErr := buildTTS(cfg); tErr == nil && ttsProc != nil {
			if cfg.StreamPacer {
				var remFn func() time.Duration
				if ot, ok := outputProc.(*pipeline.BaseOutputTransport); ok {
					remFn = ot.RemainingAudioDuration
				}
				procs = append(procs, llm.NewSentenceStreamPacer(llm.StreamPacerConfig{
					RemainingAudio: remFn,
				}))
			}
			procs = append(procs, ttsProc)
		}
	} else if strings.EqualFold(strings.TrimSpace(cfg.Mode), "realtime") {
		rtProc, rErr := buildRealtime(cfg, lctx)
		if rErr != nil {
			runCleanups()
			return nil, func() {}, rErr
		}
		procs = append(procs, rtProc)
	} else {
		if sttProc, sErr := buildSTT(cfg); sErr == nil && sttProc != nil {
			procs = append(procs, sttProc)
		}
		llmProc, lErr := buildLLM(cfg)
		if lErr != nil {
			runCleanups()
			return nil, func() {}, lErr
		}
		if strings.ToLower(strings.TrimSpace(cfg.LLM)) != "echo" {
			userAgg := llm.NewUserAggregator(lctx)
			var asstOpts []llm.AssistantAggregatorOption
			if playedSrc != nil {
				asstOpts = append(asstOpts, llm.WithPlayedDurationSource(playedSrc))
			}
			asstAgg := llm.NewAssistantAggregator(lctx, asstOpts...)
			procs = append(procs, userAgg, llmProc, asstAgg)
		} else {
			procs = append(procs, llmProc)
		}
		if ttsProc, tErr := buildTTS(cfg); tErr == nil && ttsProc != nil {
			if cfg.StreamPacer {
				var remFn func() time.Duration
				if ot, ok := outputProc.(*pipeline.BaseOutputTransport); ok {
					remFn = ot.RemainingAudioDuration
				}
				procs = append(procs, llm.NewSentenceStreamPacer(llm.StreamPacerConfig{
					RemainingAudio: remFn,
				}))
			}
			procs = append(procs, ttsProc)
		}
	}
	procs = append(procs, outputProc)

	p = pipeline.New(procs...)
	observers := []pipeline.Observer{
		rtvi.NewObserver(func(m rtvi.Message) {
			_ = p.QueueFrame(ctx, frames.NewTransportMessageUrgentFrame(m), pipeline.Downstream)
		}),
	}

	if strings.TrimSpace(cfg.RecordDir) != "" {
		sessID := fmt.Sprintf("session-%d-%d", time.Now().UTC().Unix(), sessionSeq.Add(1))
		recOpts := eval.DefaultRecordingOptions()
		recOpts.Redaction = cfg.RedactPII
		reporter := eval.NewSessionReportBuilder(sessID, recOpts)
		observers = append(observers, reporter)
		cleanups = append(cleanups, func() {
			if err := os.MkdirAll(cfg.RecordDir, 0o700); err == nil {
				reportPath := filepath.Join(cfg.RecordDir, sessID+".report.json")
				if f, ferr := os.Create(reportPath); ferr == nil {
					_ = reporter.Build().WriteJSON(f)
					_ = f.Close()
				}
			}
		})
	}

	p.SetObservers(observers)
	return p, runCleanups, nil
}

func resolveWebRTCCodec(name string) audio.AudioCodec {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "g722":
		return audio.NewG722Codec()
	case "pcma", "alaw":
		return audio.PCMACodec{}
	case "pcmu", "ulaw":
		return audio.PCMUCodec{}
	default:
		return audio.PreferredWidebandCodec()
	}
}

// NewServeHandler builds an HTTP ServeMux exposing /healthz, /readyz, /start
// (Pipecat startBotAndConnect bootstrap), /ws (WebSocket/RTVI/Protobuf/telephony),
// and SmallWebRTC endpoints (POST/PATCH /api/offer, /sessions/{sessionId}/api/offer,
// GET /webrtc-ui).
func NewServeHandler(cfg BotConfig) (http.Handler, error) {
	return NewServeHandlerWithHealth(cfg, worker.NewWorkerHealth(worker.DefaultHealthGracePeriod, 0.85))
}

// NewServeHandlerWithHealth builds the HTTP handler backed by the supplied
// WorkerHealth tracker for Kubernetes liveness (/healthz with reconnect grace)
// and readiness (/readyz with load-threshold and draining gates).
func NewServeHandlerWithHealth(cfg BotConfig, health *worker.WorkerHealth) (http.Handler, error) {
	return newServeHandler(cfg, health, nil)
}

func newServeHandler(cfg BotConfig, health *worker.WorkerHealth, harnessBackend harness.Backend) (http.Handler, error) {
	if health == nil {
		health = worker.NewWorkerHealth(worker.DefaultHealthGracePeriod, 0.85)
	}
	if _, err := buildSerializer(cfg.Transport); err != nil {
		return nil, err
	}
	if harnessBackend == nil {
		b, _, err := buildHarnessBackend(cfg)
		if err != nil {
			return nil, err
		}
		harnessBackend = b
	}
	if harnessBackend != nil {
		if _, err := buildSTT(cfg); err != nil {
			return nil, err
		}
		if strings.EqualFold(strings.TrimSpace(cfg.HarnessMode), "worker") {
			if _, err := buildLLM(cfg); err != nil {
				return nil, err
			}
		}
		if _, err := buildTTS(cfg); err != nil {
			return nil, err
		}
	} else if strings.EqualFold(strings.TrimSpace(cfg.Mode), "realtime") {
		if _, err := buildRealtime(cfg, llm.NewContext()); err != nil {
			return nil, err
		}
	} else {
		if _, err := buildSTT(cfg); err != nil {
			return nil, err
		}
		if _, err := buildLLM(cfg); err != nil {
			return nil, err
		}
		if _, err := buildTTS(cfg); err != nil {
			return nil, err
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		now := time.Now()
		healthy := health.IsHealthy(now)
		w.Header().Set("Content-Type", "application/json")
		status := "ok"
		if !healthy {
			status = "unhealthy"
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":             status,
			"version":            buildVersionInfo().Version,
			"mode":               cfg.Mode,
			"harness":            cfg.Harness,
			"harness_mode":       cfg.HarnessMode,
			"draining":           health.IsDraining(),
			"load":               health.Load(),
			"transport":          cfg.Transport,
			"stt":                cfg.STT,
			"llm":                cfg.LLM,
			"tts":                cfg.TTS,
			"vad":                cfg.VADEnabled,
			"smartturn":          cfg.SmartTurnEnabled,
			"false_interruption": cfg.FalseInterruption,
			"stream_pacer":       cfg.StreamPacer,
		})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		now := time.Now()
		ready := health.AcceptingJobs(now)
		w.Header().Set("Content-Type", "application/json")
		status := "ready"
		if !ready {
			status = "not_ready"
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":   status,
			"draining": health.IsDraining(),
			"load":     health.Load(),
		})
	})

	webrtcHandler := webrtctransport.NewRequestHandler(webrtctransport.Config{
		Codec: resolveWebRTCCodec(cfg.WebRTCCodec),
	}, func(sessCtx context.Context, pcID string, tr *webrtctransport.Transport) {
		p, cleanup, err := assembleAgentPipeline(sessCtx, cfg, tr.Input(), tr.Output(), tr.Output(), harnessBackend)
		if err != nil {
			slog.Error("assemble webrtc pipeline failed", "pc_id", pcID, "error", err)
			return
		}
		defer cleanup()
		if err := p.Start(sessCtx); err != nil {
			slog.Error("start webrtc pipeline failed", "pc_id", pcID, "error", err)
			return
		}
		_ = p.QueueFrame(sessCtx, frames.NewStartFrame(), pipeline.Downstream)
		select {
		case <-p.Done():
		case <-sessCtx.Done():
		}
		_ = p.Stop(context.Background())
	})
	var fileStorage pipeline.FileStorage
	if strings.TrimSpace(cfg.UploadsDir) != "" {
		if err := cfg.Home.EnsureDir(cfg.UploadsDir); err != nil {
			return nil, fmt.Errorf("init uploads dir: %w", err)
		}
		st, err := pipeline.NewLocalFileStorage(cfg.UploadsDir, pipeline.DefaultMaxUploadBytes)
		if err != nil {
			return nil, fmt.Errorf("init uploads storage: %w", err)
		}
		fileStorage = st
	}
	webrtcHandler.RegisterRoutes(mux)
	registerStartRoutes(mux, cfg, webrtcHandler, fileStorage)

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

		p, cleanup, err := assembleAgentPipeline(r.Context(), cfg, tr.Input(), tr.Output(), nil, harnessBackend)
		if err != nil {
			slog.Error("assemble websocket pipeline failed", "error", err)
			return
		}
		defer cleanup()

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

func runAgentWithConfig(ctx context.Context, cfg BotConfig) error {
	harnessBackend, closeHarness, err := buildHarnessBackend(cfg)
	if err != nil {
		return err
	}
	defer func() { _ = closeHarness() }()

	mode := strings.ToLower(strings.TrimSpace(cfg.Transport))
	switch mode {
	case "local":
		sess, err := localtransport.StartSystemAudio(ctx, localtransport.DeviceConfig{
			InputDevice:  cfg.LocalInputDevice,
			OutputDevice: cfg.LocalOutputDevice,
			SampleRate:   16000,
			NumChannels:  1,
		})
		if err != nil {
			return err
		}
		defer func() { _ = sess.Close() }()
		p, cleanup, err := assembleAgentPipeline(ctx, cfg, sess.Transport.Input(), sess.Transport.Output(), nil, harnessBackend)
		if err != nil {
			return err
		}
		defer cleanup()
		if err := p.Start(ctx); err != nil {
			return err
		}
		_ = p.QueueFrame(ctx, frames.NewStartFrame(), pipeline.Downstream)
		select {
		case <-ctx.Done():
		case <-p.Done():
		}
		return p.Stop(context.Background())

	case "sip":
		tr, err := siptransport.NewTransport(siptransport.Config{
			Codec: audio.NewG722Codec(),
		})
		if err != nil {
			return err
		}
		defer func() { _ = tr.Close() }()
		p, cleanup, err := assembleAgentPipeline(ctx, cfg, tr.Input(), tr.Output(), tr.Output(), harnessBackend)
		if err != nil {
			return err
		}
		defer cleanup()
		if err := p.Start(ctx); err != nil {
			return err
		}
		_ = p.QueueFrame(ctx, frames.NewStartFrame(), pipeline.Downstream)
		slog.Info("pipego SIP RTP session ready", "rtp_addr", tr.LocalRTPAddr().String())
		select {
		case <-ctx.Done():
		case <-p.Done():
		}
		return p.Stop(context.Background())

	default:
		health := worker.NewWorkerHealth(worker.DefaultHealthGracePeriod, 0.85)
		handler, err := newServeHandler(cfg, health, harnessBackend)
		if err != nil {
			return err
		}
		srv := &http.Server{
			Addr:              cfg.Addr,
			Handler:           handler,
			ReadHeaderTimeout: 10 * time.Second,
		}
		go func() {
			<-ctx.Done()
			health.StartDraining()
			drainDur := time.Duration(cfg.DrainTimeoutSec) * time.Second
			if drainDur <= 0 {
				drainDur = 15 * time.Second
			}
			shutCtx, cancel := context.WithTimeout(context.Background(), drainDur)
			defer cancel()
			_ = srv.Shutdown(shutCtx)
		}()
		slog.Info("starting pipego server",
			"addr", cfg.Addr,
			"mode", cfg.Mode,
			"harness", cfg.Harness,
			"harness_mode", cfg.HarnessMode,
			"transport", cfg.Transport,
			"stt", cfg.STT,
			"llm", cfg.LLM,
			"tts", cfg.TTS,
			"vad", cfg.VADEnabled,
			"smartturn", cfg.SmartTurnEnabled,
			"false_interruption", cfg.FalseInterruption,
			"stream_pacer", cfg.StreamPacer,
		)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	}
}

func bindBotFlags(cmd *cobra.Command) func(cmd *cobra.Command) (BotConfig, error) {
	var configPath, addr, mode, realtimeProv, transport, sttProv, llmProv, ttsProv, model, voice, recordDir, uploadsDir string
	var harnessKind, harnessMode, harnessWorkDir, harnessInterrupt, harnessRPCSocket, harnessRPCCommand, harnessThinking string
	var harnessDurableStore, harnessDurablePath, harnessApprovalPolicy string
	var vadEnabled, smartTurnEnabled, falseInterruption, streamPacer, recordEnabled, uploadsEnabled, redactPII bool
	var harnessInheritPiGHome, harnessNoSession bool
	var drainTimeoutSec int

	cmd.Flags().StringVarP(&configPath, "config", "c", "", "Path to bot YAML, TOML, or JSON configuration file")
	cmd.Flags().StringVar(&addr, "addr", "", "HTTP listen address (default :7860)")
	cmd.Flags().StringVar(&mode, "mode", "", "Agent pipeline mode: cascade (STT+LLM+TTS) or realtime (speech-to-speech)")
	cmd.Flags().StringVar(&realtimeProv, "realtime", "", "Realtime provider when --mode=realtime (openai, google, azure-voice-live)")
	cmd.Flags().StringVar(&transport, "transport", "", "Transport (run `pipego list transports` for all supported options)")
	cmd.Flags().StringVar(&sttProv, "stt", "", "STT provider (run `pipego list stt` for all supported options)")
	cmd.Flags().StringVar(&llmProv, "llm", "", "LLM provider (run `pipego list llm` for all supported options)")
	cmd.Flags().StringVar(&ttsProv, "tts", "", "TTS provider (run `pipego list tts` for all supported options)")
	cmd.Flags().StringVar(&model, "model", "", "Override LLM, Realtime, or Harness provider/model spec")
	cmd.Flags().StringVar(&voice, "voice", "", "Override TTS or Realtime voice ID")
	cmd.Flags().StringVar(&harnessKind, "harness", "", "Agent harness backend: none, pig-embed (in-process coding), pig-durable (crash-recoverable SQLite/JSONL), or pig-rpc")
	cmd.Flags().StringVar(&harnessMode, "harness-mode", "", "Harness orchestration mode: inline (Mode A) or worker (Mode B)")
	cmd.Flags().StringVar(&harnessWorkDir, "harness-work-dir", "", "Working directory for the coding agent harness")
	cmd.Flags().StringVar(&harnessInterrupt, "harness-interrupt", "", "Barge-in interruption policy for inline harness: steer, abort, or follow_up")
	cmd.Flags().BoolVar(&harnessInheritPiGHome, "harness-inherit-pig-home", false, "Use ~/.pig ($PIG_HOME) instead of $PIPEGO_HOME/agent for pig-embed / pig-durable")
	cmd.Flags().StringVar(&harnessRPCSocket, "harness-rpc-socket", "", "Unix socket path for `pig --mode rpc --listen` daemon (pig-rpc)")
	cmd.Flags().StringVar(&harnessRPCCommand, "harness-rpc-command", "", "Harness executable for stdio RPC mode (default pig)")
	cmd.Flags().BoolVar(&harnessNoSession, "harness-no-session", false, "Run harness sessions ephemerally without persisting history")
	cmd.Flags().StringVar(&harnessThinking, "harness-thinking", "", "Reasoning thinking level passed to the harness (off, low, medium, high)")
	cmd.Flags().StringVar(&harnessDurableStore, "harness-durable-store", "", "Durable storage backend for pig-durable: sqlite (default), jsonl, or memory")
	cmd.Flags().StringVar(&harnessDurablePath, "harness-durable-path", "", "Durable storage file/dir path (default: $PIPEGO_HOME/agent/durable/state.db)")
	cmd.Flags().StringVar(&harnessApprovalPolicy, "harness-approval-policy", "", "Crash-recoverable tool approval gate for pig-durable: none, risky, or all")
	cmd.Flags().BoolVar(&vadEnabled, "vad", false, "Enable Silero VAD + TurnController")
	cmd.Flags().BoolVar(&smartTurnEnabled, "smartturn", false, "Enable SmartTurn v3.2 semantic end-of-turn detection")
	cmd.Flags().BoolVar(&falseInterruption, "false-interruption", false, "Enable false-interruption pause/resume and backchannel boundary guard")
	cmd.Flags().BoolVar(&streamPacer, "stream-pacer", false, "Enable audio-budget TTS SentenceStreamPacer")
	cmd.Flags().BoolVar(&recordEnabled, "record", false, "Export per-session SessionReport JSON files into $PIPEGO_HOME/data/recordings")
	cmd.Flags().StringVar(&recordDir, "record-dir", "", "Directory to export per-session SessionReport JSON files (or \"auto\" for $PIPEGO_HOME/data/recordings)")
	cmd.Flags().BoolVar(&uploadsEnabled, "uploads", false, "Persist session-scoped client file uploads into $PIPEGO_HOME/data/uploads")
	cmd.Flags().StringVar(&uploadsDir, "uploads-dir", "", "Directory to persist session-scoped client file uploads (or \"auto\" for $PIPEGO_HOME/data/uploads)")
	cmd.Flags().BoolVar(&redactPII, "redact-pii", false, "Redact emails, phone numbers, SSNs, and card numbers in exported SessionReports")
	cmd.Flags().IntVar(&drainTimeoutSec, "drain-timeout", 0, "Graceful shutdown drain timeout in seconds (default 15)")

	return func(cmd *cobra.Command) (BotConfig, error) {
		home, noGlobal, err := resolveCmdHome(cmd)
		if err != nil {
			return BotConfig{}, err
		}
		cfg, err := LoadBotConfigWithOptions(configPath, LoadConfigOptions{
			Home:           home,
			NoGlobalConfig: noGlobal,
		})
		if err != nil {
			return cfg, err
		}
		if addr != "" {
			cfg.Addr = addr
		}
		if mode != "" {
			cfg.Mode = mode
		}
		if realtimeProv != "" {
			cfg.RealtimeProvider = realtimeProv
		}
		if transport != "" {
			cfg.Transport = transport
		}
		if sttProv != "" {
			cfg.STT = sttProv
		}
		if llmProv != "" {
			cfg.LLM = llmProv
		}
		if ttsProv != "" {
			cfg.TTS = ttsProv
		}
		if model != "" {
			cfg.Model = model
		}
		if voice != "" {
			cfg.Voice = voice
		}
		if harnessKind != "" {
			cfg.Harness = harnessKind
		}
		if harnessMode != "" {
			cfg.HarnessMode = harnessMode
		}
		if harnessWorkDir != "" {
			cfg.HarnessWorkDir = harnessWorkDir
		}
		if harnessInterrupt != "" {
			cfg.HarnessInterruptPolicy = harnessInterrupt
		}
		if cmd.Flags().Changed("harness-inherit-pig-home") {
			cfg.HarnessInheritPiGHome = harnessInheritPiGHome
		}
		if harnessRPCSocket != "" {
			cfg.HarnessRPCSocket = harnessRPCSocket
		}
		if harnessRPCCommand != "" {
			cfg.HarnessRPCCommand = harnessRPCCommand
		}
		if cmd.Flags().Changed("harness-no-session") {
			cfg.HarnessNoSession = harnessNoSession
		}
		if harnessThinking != "" {
			cfg.HarnessThinkingLevel = harnessThinking
		}
		if harnessDurableStore != "" {
			cfg.HarnessDurableStore = harnessDurableStore
		}
		if harnessDurablePath != "" {
			cfg.HarnessDurablePath = harnessDurablePath
		}
		if harnessApprovalPolicy != "" {
			cfg.HarnessApprovalPolicy = harnessApprovalPolicy
		}
		if recordDir != "" {
			cfg.RecordDir = home.ResolveAutoPath(recordDir, home.RecordingsDir)
		} else if cmd.Flags().Changed("record") {
			if recordEnabled {
				cfg.RecordDir = home.RecordingsDir
			} else {
				cfg.RecordDir = ""
			}
		}
		if uploadsDir != "" {
			cfg.UploadsDir = home.ResolveAutoPath(uploadsDir, home.UploadsDir)
		} else if cmd.Flags().Changed("uploads") {
			if uploadsEnabled {
				cfg.UploadsDir = home.UploadsDir
			} else {
				cfg.UploadsDir = ""
			}
		}
		if cmd.Flags().Changed("vad") {
			cfg.VADEnabled = vadEnabled
		}
		if cmd.Flags().Changed("smartturn") {
			cfg.SmartTurnEnabled = smartTurnEnabled
		}
		if cmd.Flags().Changed("false-interruption") {
			cfg.FalseInterruption = falseInterruption
		}
		if cmd.Flags().Changed("stream-pacer") {
			cfg.StreamPacer = streamPacer
		}
		if cmd.Flags().Changed("redact-pii") {
			cfg.RedactPII = redactPII
		}
		if cmd.Flags().Changed("drain-timeout") && drainTimeoutSec > 0 {
			cfg.DrainTimeoutSec = drainTimeoutSec
		}
		return cfg, nil
	}
}

func newServeCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "serve",
		Short: "Start a multi-session production PipeGo server (/ws, /api/offer, /webrtc-ui, /healthz, /readyz)",
	}
	resolve := bindBotFlags(cmd)
	cmd.RunE = func(cmd *cobra.Command, _ []string) error {
		cfg, err := resolve(cmd)
		if err != nil {
			return err
		}
		ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()
		return runAgentWithConfig(ctx, cfg)
	}
	return cmd
}

func newRunCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "run",
		Short: "Run a local developer PipeGo voice agent (defaults to WebRTC playground or --transport local|sip|websocket)",
	}
	resolve := bindBotFlags(cmd)
	cmd.RunE = func(cmd *cobra.Command, _ []string) error {
		cfg, err := resolve(cmd)
		if err != nil {
			return err
		}
		if !cmd.Flags().Changed("transport") && os.Getenv("PIPEGO_TRANSPORT") == "" && cfg.Transport == "websocket" {
			cfg.Transport = "webrtc"
		}
		ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()
		return runAgentWithConfig(ctx, cfg)
	}
	return cmd
}

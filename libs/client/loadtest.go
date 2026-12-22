package client

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"sync"
	"time"
)

// LoadTestConfig configures a concurrent RTVI WebSocket load test against a
// PipeGo or Pipecat server.
type LoadTestConfig struct {
	URL         string
	Concurrency int
	Prompts     []string
	TurnTimeout time.Duration
	Headers     http.Header
}

// LoadTestSummary aggregates connection and time-to-first-token (TTFT) metrics
// across all simulated client sessions.
type LoadTestSummary struct {
	TotalSessions int
	Succeeded     int
	Failed        int
	TotalDuration time.Duration
	ConnectP50    time.Duration
	ConnectP95    time.Duration
	ConnectP99    time.Duration
	TTFTP50       time.Duration
	TTFTP95       time.Duration
	TTFTP99       time.Duration
	Errors        []string
}

// RunLoadTest opens cfg.Concurrency concurrent RTVIClient sessions against cfg.URL,
// sends each prompt in cfg.Prompts, and computes connect and TTFT percentiles.
func RunLoadTest(ctx context.Context, cfg LoadTestConfig) (LoadTestSummary, error) {
	if cfg.URL == "" {
		return LoadTestSummary{}, errors.New("LoadTestConfig.URL is required")
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 1
	}
	if len(cfg.Prompts) == 0 {
		cfg.Prompts = []string{"hello"}
	}
	if cfg.TurnTimeout <= 0 {
		cfg.TurnTimeout = 5 * time.Second
	}

	start := time.Now()
	var (
		mu       sync.Mutex
		connLats []time.Duration
		ttftLats []time.Duration
		errs     []string
		okCount  int
		wg       sync.WaitGroup
	)

	for range cfg.Concurrency {
		wg.Go(func() {
			cLat, tLats, err := runSingleLoadSession(ctx, cfg)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs = append(errs, err.Error())
				return
			}
			okCount++
			connLats = append(connLats, cLat)
			ttftLats = append(ttftLats, tLats...)
		})
	}
	wg.Wait()

	return LoadTestSummary{
		TotalSessions: cfg.Concurrency,
		Succeeded:     okCount,
		Failed:        cfg.Concurrency - okCount,
		TotalDuration: time.Since(start),
		ConnectP50:    percentile(connLats, 0.50),
		ConnectP95:    percentile(connLats, 0.95),
		ConnectP99:    percentile(connLats, 0.99),
		TTFTP50:       percentile(ttftLats, 0.50),
		TTFTP95:       percentile(ttftLats, 0.95),
		TTFTP99:       percentile(ttftLats, 0.99),
		Errors:        errs,
	}, nil
}

func runSingleLoadSession(ctx context.Context, cfg LoadTestConfig) (time.Duration, []time.Duration, error) {
	firstTokenCh := make(chan struct{}, 1)
	turnEndCh := make(chan struct{}, 1)

	dialStart := time.Now()
	c, err := DialRTVI(ctx, cfg.URL, RTVIConfig{
		Headers:          cfg.Headers,
		HandshakeTimeout: cfg.TurnTimeout,
		OnBotText: func(_ string) {
			select {
			case firstTokenCh <- struct{}{}:
			default:
			}
		},
		OnBotTurnEnd: func() {
			select {
			case turnEndCh <- struct{}{}:
			default:
			}
		},
	})
	if err != nil {
		return 0, nil, err
	}
	connLat := time.Since(dialStart)
	defer func() { _ = c.Disconnect(context.Background()) }()

	ttfts := make([]time.Duration, 0, len(cfg.Prompts))
	for _, prompt := range cfg.Prompts {
		// Drain stale signals before starting this turn.
		select {
		case <-firstTokenCh:
		default:
		}
		select {
		case <-turnEndCh:
		default:
		}

		t0 := time.Now()
		if err := c.SendText(ctx, prompt); err != nil {
			return connLat, ttfts, err
		}
		timer := time.NewTimer(cfg.TurnTimeout)
		select {
		case <-firstTokenCh:
			ttfts = append(ttfts, time.Since(t0))
		case <-timer.C:
			return connLat, ttfts, errors.New("timed out waiting for first bot token")
		case <-ctx.Done():
			timer.Stop()
			return connLat, ttfts, ctx.Err()
		}
		timer.Stop()

		// Wait briefly for turn end if emitted.
		endTimer := time.NewTimer(200 * time.Millisecond)
		select {
		case <-turnEndCh:
		case <-endTimer.C:
		case <-ctx.Done():
		}
		endTimer.Stop()
	}
	return connLat, ttfts, nil
}

func percentile(samples []time.Duration, p float64) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	cp := append([]time.Duration(nil), samples...)
	slices.Sort(cp)
	idx := int(float64(len(cp)-1) * p)
	idx = max(0, min(len(cp)-1, idx))
	return cp[idx]
}

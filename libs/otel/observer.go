package otel

import (
	"context"
	"sync"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// Observer records OpenTelemetry metrics and trace events for pipeline frame flow.
// It depends solely on the OpenTelemetry API; applications wire SDKs and exporters.
type Observer struct {
	tracer        trace.Tracer
	ttfbHist      metric.Float64Histogram
	frameCounter  metric.Int64Counter
	interruptCnt  metric.Int64Counter
	mu            sync.Mutex
	seen          map[uint64]struct{}
	interruptions int64
	framesPushed  int64
}

// NewObserver creates an OpenTelemetry pipeline Observer using the provided
// MeterProvider and TracerProvider (nil defaults to no-op providers).
func NewObserver(mp metric.MeterProvider, tp trace.TracerProvider) (*Observer, error) {
	if mp == nil {
		mp = noop.NewMeterProvider()
	}
	if tp == nil {
		tp = tracenoop.NewTracerProvider()
	}
	meter := mp.Meter("github.com/greatacademy/pipego/libs/otel")

	ttfbHist, err := meter.Float64Histogram(
		"pipego.ttfb.seconds",
		metric.WithDescription("Time to first byte emitted by pipeline services"),
		metric.WithUnit("s"),
	)
	if err != nil {
		return nil, err
	}
	frameCounter, err := meter.Int64Counter(
		"pipego.frames.pushed",
		metric.WithDescription("Total frames pushed across pipeline processors"),
	)
	if err != nil {
		return nil, err
	}
	interruptCnt, err := meter.Int64Counter(
		"pipego.interruptions.total",
		metric.WithDescription("Total user barge-in interruptions"),
	)
	if err != nil {
		return nil, err
	}

	return &Observer{
		tracer:       tp.Tracer("github.com/greatacademy/pipego/libs/otel"),
		ttfbHist:     ttfbHist,
		frameCounter: frameCounter,
		interruptCnt: interruptCnt,
		seen:         make(map[uint64]struct{}),
	}, nil
}

// OnProcessFrame is a no-op; metrics are recorded when frames are pushed.
func (o *Observer) OnProcessFrame(pipeline.FrameEvent) {}

// OnPushFrame records frame counts, interruptions, and service TTFB histograms.
func (o *Observer) OnPushFrame(ev pipeline.FrameEvent) {
	if ev.Frame == nil {
		return
	}
	ctx := context.Background()
	o.frameCounter.Add(ctx, 1, metric.WithAttributes(
		attribute.String("processor", ev.Processor),
		attribute.String("direction", ev.Direction.String()),
	))

	o.mu.Lock()
	o.framesPushed++
	if _, dup := o.seen[ev.Frame.ID()]; dup {
		o.mu.Unlock()
		return
	}
	o.seen[ev.Frame.ID()] = struct{}{}
	o.mu.Unlock()

	switch f := ev.Frame.(type) {
	case *frames.InterruptionFrame:
		o.mu.Lock()
		o.interruptions++
		o.mu.Unlock()
		o.interruptCnt.Add(ctx, 1, metric.WithAttributes(attribute.String("processor", ev.Processor)))
	case *frames.MetricsFrame:
		for _, d := range f.Data {
			if d.Kind == frames.MetricsKindTTFB {
				o.ttfbHist.Record(ctx, d.Value, metric.WithAttributes(
					attribute.String("processor", d.Processor),
					attribute.String("model", d.Model),
				))
			}
		}
	}
}

// Stats returns local counters useful for diagnostics and unit tests.
func (o *Observer) Stats() (framesPushed, interruptions int64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.framesPushed, o.interruptions
}

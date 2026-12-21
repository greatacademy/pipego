package bus

import (
	"context"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// FramePayload wraps a pipeline frame and its direction for bus transport.
type FramePayload struct {
	Frame     frames.Frame
	Direction pipeline.Direction
}

// BridgeProcessor connects a pipeline edge to a WorkerBus so frames can be
// sent to and received from other workers.
type BridgeProcessor struct {
	*pipeline.BaseProcessor

	bus         WorkerBus
	workerName  string
	targetName  string
	unsubscribe func()
}

// NewBridgeProcessor creates a BridgeProcessor for workerName sending frames to targetName.
func NewBridgeProcessor(workerName, targetName string, wb WorkerBus) *BridgeProcessor {
	bp := &BridgeProcessor{
		bus:        wb,
		workerName: workerName,
		targetName: targetName,
	}
	bp.BaseProcessor = pipeline.NewBaseProcessor("BusBridge:"+workerName, bp.handleFrame)
	return bp
}

// Start subscribes to incoming bus frames and starts the underlying processor loop.
func (bp *BridgeProcessor) Start(ctx context.Context) error {
	bp.unsubscribe = bp.bus.Subscribe(bp.workerName, func(mctx context.Context, msg Message) error {
		if msg.Kind != KindFrame {
			return nil
		}
		fp, ok := msg.Payload.(FramePayload)
		if !ok {
			return nil
		}
		return bp.PushFrame(mctx, fp.Frame, fp.Direction)
	})
	return bp.BaseProcessor.Start(ctx)
}

// Stop unsubscribes from the bus and stops the processor.
func (bp *BridgeProcessor) Stop(ctx context.Context) error {
	if bp.unsubscribe != nil {
		bp.unsubscribe()
		bp.unsubscribe = nil
	}
	return bp.BaseProcessor.Stop(ctx)
}

func (bp *BridgeProcessor) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	// Forward locally and publish to target worker if configured.
	if bp.targetName != "" {
		msg := NewMessage(KindFrame, bp.workerName, bp.targetName, FramePayload{
			Frame:     frame,
			Direction: dir,
		})
		if err := bp.bus.Publish(ctx, msg); err != nil {
			return err
		}
	}
	return bp.PushFrame(ctx, frame, dir)
}

package natsjetstream

import (
	"context"

	"github.com/zhiyunliu/glue/queue"
	"github.com/zhiyunliu/queue-nats/natsdelay"
)

func (p *Producer) appendDelay(ctx context.Context, orgQueue string, msg queue.Message, delaySeconds int64) error {
	tmpProcessor, ok := p.delayQueueMap.Load(orgQueue)
	if !ok {
		processor := natsdelay.NewProcessor(orgQueue, p.opts.DelayInterval, p.BatchPush)
		actual, loaded := p.delayQueueMap.LoadOrStore(orgQueue, processor)
		if !loaded {
			_ = processor.Start(p.closeChan)
		}
		tmpProcessor = actual
	}
	return tmpProcessor.(queue.DelayProcessor).AppendMessage(ctx, msg, delaySeconds)
}

// BatchPush publishes multiple messages to the same JetStream subject in sequence.
// It also serves as the DelayCallback invoked by the delay processor.
func (p *Producer) BatchPush(ctx context.Context, key string, msgList ...queue.Message) error {
	for _, msg := range msgList {
		if err := p.Push(ctx, key, msg); err != nil {
			return err
		}
	}
	return nil
}

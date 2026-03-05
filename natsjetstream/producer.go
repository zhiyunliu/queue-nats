package natsjetstream

import (
	"context"
	"sync"

	gnat "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/zhiyunliu/glue/config"
	"github.com/zhiyunliu/glue/queue"
)

var _ queue.IMQP = (*Producer)(nil)

// Producer publishes messages to NATS JetStream subjects.
type Producer struct {
	conn          *gnat.Conn
	js            jetstream.JetStream
	opts          *ProducerOptions
	delayQueueMap *sync.Map
	closeChan     chan struct{}
	onceLock      sync.Once
}

// NewProducer creates a new JetStream producer using the provided glue config.
func NewProducer(cfg config.Config, opts ...queue.Option) (p *Producer, err error) {
	p = &Producer{
		closeChan:     make(chan struct{}),
		delayQueueMap: &sync.Map{},
	}
	p.conn, err = getNatsConn(cfg, opts...)
	if err != nil {
		return nil, err
	}
	p.js, err = jetstream.New(p.conn)
	if err != nil {
		p.conn.Close()
		return nil, err
	}
	p.opts = &ProducerOptions{DelayInterval: 2}
	_ = cfg.ScanTo(p.opts)
	return
}

func (p *Producer) Name() string { return Proto }

func (p *Producer) Push(ctx context.Context, key string, msg queue.Message) error {
	data, err := msg.MarshalBinary()
	if err != nil {
		return err
	}
	_, err = p.js.Publish(ctx, key, data)
	return err
}

func (p *Producer) DelayPush(ctx context.Context, key string, msg queue.Message, delaySeconds int64) error {
	if delaySeconds <= 0 {
		return p.Push(ctx, key, msg)
	}
	return p.appendDelay(ctx, key, msg, delaySeconds)
}

func (p *Producer) Close() error {
	p.onceLock.Do(func() { close(p.closeChan) })
	p.conn.Close()
	return nil
}

type producerResolver struct{}

func (s *producerResolver) Name() string { return Proto }
func (s *producerResolver) Resolve(cfg config.Config, opts ...queue.Option) (queue.IMQP, error) {
	return NewProducer(cfg, opts...)
}

func init() {
	queue.RegisterProducer(&producerResolver{})
}

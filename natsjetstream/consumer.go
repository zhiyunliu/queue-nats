package natsjetstream

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	gnat "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/zhiyunliu/glue/config"
	"github.com/zhiyunliu/glue/global"
	"github.com/zhiyunliu/glue/log"
	"github.com/zhiyunliu/glue/queue"
	cmap "github.com/orcaman/concurrent-map/v2"
)

var _ queue.IMQC = (*Consumer)(nil)

// QueueItem binds a task descriptor and its callback.
type QueueItem struct {
	queue.TaskInfo
	callback queue.ConsumeCallback
	consCtx  jetstream.ConsumeContext
}

// Consumer subscribes to JetStream subjects using durable pull consumers.
type Consumer struct {
	proto            string
	configName       string
	groupName        string
	deadLetterQueue  string
	enableDeadLetter bool
	conn             *gnat.Conn
	js               jetstream.JetStream
	queues           cmap.ConcurrentMap[string, *QueueItem]
	closeCh          chan struct{}
	once             sync.Once
	config           config.Config
}

// NewConsumer constructs a Consumer; Connect must be called before Start.
func NewConsumer(proto, configName string, cfg config.Config) (*Consumer, error) {
	return &Consumer{
		proto:      proto,
		configName: configName,
		config:     cfg,
		closeCh:    make(chan struct{}),
		queues:     cmap.New[*QueueItem](),
	}, nil
}

func (c *Consumer) ServerURL() string {
	return fmt.Sprintf("%s://%s-%s", c.proto, global.LocalIp, c.configName)
}

func (c *Consumer) Connect() (err error) {
	c.conn, err = getNatsConn(c.config)
	if err != nil {
		return
	}
	c.js, err = jetstream.New(c.conn)
	if err != nil {
		return
	}

	copts := &ConsumerOptions{}
	_ = c.config.ScanTo(copts)
	c.deadLetterQueue = copts.DeadLetterQueue
	c.enableDeadLetter = len(c.deadLetterQueue) > 0
	c.groupName = copts.GroupName
	if c.groupName == "" {
		c.groupName = global.AppName
	}
	if c.groupName == "" {
		c.groupName = "glue-queue"
	}
	return
}

func (c *Consumer) Consume(task queue.TaskInfo, callback queue.ConsumeCallback) error {
	queueName := task.GetQueue()
	if strings.EqualFold(queueName, "") {
		return fmt.Errorf("队列名称不能为空")
	}
	if callback == nil {
		return fmt.Errorf("queue:%s, 回调函数不能为nil", queueName)
	}
	item := &QueueItem{TaskInfo: task, callback: callback}
	c.queues.SetIfAbsent(queueName, item)
	return nil
}

func (c *Consumer) Unconsume(queueName string) {
	if item, ok := c.queues.Get(queueName); ok && item.consCtx != nil {
		item.consCtx.Stop()
	}
	c.queues.Remove(queueName)
}

func (c *Consumer) Start() error {
	ctx := context.Background()

	for entry := range c.queues.IterBuffered() {
		item := entry.Val
		subject := item.GetQueue()

		stream, err := c.ensureStream(ctx, subject)
		if err != nil {
			return fmt.Errorf("natsjetstream ensure stream for %s: %w", subject, err)
		}

		durableName := c.durableName(subject)
		concurrency := item.GetConcurrency()
		if concurrency <= 0 {
			concurrency = queue.DefaultMaxQueueLen
		}
		maxDeliver := int(queue.MaxRetrtCount) + 1

		jsCons, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
			Durable:        durableName,
			AckPolicy:      jetstream.AckExplicitPolicy,
			DeliverPolicy:  jetstream.DeliverAllPolicy,
			AckWait:        30 * time.Second,
			MaxDeliver:     maxDeliver,
			FilterSubject:  subject,
		})
		if err != nil {
			return fmt.Errorf("natsjetstream create consumer for %s: %w", subject, err)
		}

		consCtx, err := jsCons.Consume(c.buildHandler(item), jetstream.PullMaxMessages(concurrency))
		if err != nil {
			return fmt.Errorf("natsjetstream consume %s: %w", subject, err)
		}
		item.consCtx = consCtx
	}

	go func() {
		for {
			select {
			case <-c.closeCh:
				return
			}
		}
	}()

	return nil
}

func (c *Consumer) buildHandler(item *QueueItem) jetstream.MessageHandler {
	return func(msg jetstream.Msg) {
		jsMsg := &jsMessage{msg: msg}
		meta, _ := msg.Metadata()
		if meta != nil && meta.NumDelivered > uint64(queue.MaxRetrtCount) {
			_ = msg.Term()
			if c.enableDeadLetter && !strings.EqualFold(item.GetQueue(), c.deadLetterQueue) {
				c.writeToDeadLetter(item.GetQueue(), msg.Data())
			}
			return
		}
		item.callback(jsMsg)
	}
}

func (c *Consumer) writeToDeadLetter(subject string, data []byte) {
	if !c.enableDeadLetter {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := c.js.Publish(ctx, c.deadLetterQueue, data); err != nil {
		log.Errorf("natsjetstream: dead letter publish to %s: %v", c.deadLetterQueue, err)
	}
}

// ensureStream creates the stream for the given subject if it doesn't already exist.
func (c *Consumer) ensureStream(ctx context.Context, subject string) (jetstream.Stream, error) {
	streamName := subjectToStreamName(subject)
	stream, err := c.js.Stream(ctx, streamName)
	if err == nil {
		return stream, nil
	}
	stream, err = c.js.CreateStream(ctx, jetstream.StreamConfig{
		Name:     streamName,
		Subjects: []string{subject},
	})
	return stream, err
}

func (c *Consumer) durableName(subject string) string {
	safe := strings.NewReplacer(".", "-", "*", "any", ">", "all").Replace(subject)
	return fmt.Sprintf("%s-%s", c.groupName, safe)
}

// subjectToStreamName converts a NATS subject to a valid stream name.
func subjectToStreamName(subject string) string {
	return strings.NewReplacer(".", "-", "*", "any", ">", "all").Replace(subject)
}

func (c *Consumer) Close() error {
	c.once.Do(func() { close(c.closeCh) })
	for entry := range c.queues.IterBuffered() {
		if entry.Val.consCtx != nil {
			entry.Val.consCtx.Stop()
		}
	}
	if c.conn != nil {
		_ = c.conn.Drain()
	}
	return nil
}

type consumeResolver struct{}

func (s *consumeResolver) Name() string { return Proto }
func (s *consumeResolver) Resolve(configName string, cfg config.Config) (queue.IMQC, error) {
	return NewConsumer(s.Name(), configName, cfg)
}

func init() {
	queue.RegisterConsumer(&consumeResolver{})
}

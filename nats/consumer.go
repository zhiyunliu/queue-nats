package nats

import (
	"fmt"
	"strings"
	"sync"

	gnat "github.com/nats-io/nats.go"
	cmap "github.com/orcaman/concurrent-map/v2"
	"github.com/zhiyunliu/glue/config"
	"github.com/zhiyunliu/glue/global"
	"github.com/zhiyunliu/glue/queue"
)

var _ queue.IMQC = (*Consumer)(nil)

// QueueItem holds the subscription metadata and callback for a single NATS subject.
type QueueItem struct {
	queue.TaskInfo
	callback queue.ConsumeCallback
	msgChan  chan *gnat.Msg
	subs     []*gnat.Subscription
}

// Consumer subscribes to NATS subjects and dispatches messages to registered callbacks.
type Consumer struct {
	proto           string
	configName      string
	groupName       string
	deadLetterQueue string
	enableDeadLetter bool
	conn            *gnat.Conn
	queues          cmap.ConcurrentMap[string, *QueueItem]
	closeCh         chan struct{}
	once            sync.Once
	wg              sync.WaitGroup
	config          config.Config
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
	ccfg := &ConsumerConfig{}
	_ = c.config.ScanTo(ccfg)
	c.deadLetterQueue = ccfg.DeadLetterQueue
	c.enableDeadLetter = len(c.deadLetterQueue) > 0
	c.groupName = ccfg.GroupName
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
	if item, ok := c.queues.Get(queueName); ok {
		for _, sub := range item.subs {
			_ = sub.Unsubscribe()
		}
		if item.msgChan != nil {
			close(item.msgChan)
		}
	}
	c.queues.Remove(queueName)
}

func (c *Consumer) Start() error {
	for entry := range c.queues.IterBuffered() {
		item := entry.Val
		concurrency := item.GetConcurrency()
		if concurrency <= 0 {
			concurrency = queue.DefaultMaxQueueLen
		}
		item.msgChan = make(chan *gnat.Msg, concurrency*2)

		sub, err := c.conn.QueueSubscribe(item.GetQueue(), c.groupName, func(msg *gnat.Msg) {
			select {
			case item.msgChan <- msg:
			case <-c.closeCh:
			}
		})
		if err != nil {
			return fmt.Errorf("nats subscribe %s: %w", item.GetQueue(), err)
		}
		item.subs = append(item.subs, sub)

		c.wg.Add(concurrency)
		for i := 0; i < concurrency; i++ {
			go c.work(item)
		}
	}
	return c.conn.Flush()
}

func (c *Consumer) work(item *QueueItem) {
	defer c.wg.Done()
	for {
		select {
		case msg, ok := <-item.msgChan:
			if !ok {
				return
			}
			nMsg := &natsMessage{msg: msg}
			item.callback(nMsg)
			if nMsg.err != nil && c.enableDeadLetter &&
				nMsg.RetryCount() >= queue.MaxRetrtCount &&
				!strings.EqualFold(item.GetQueue(), c.deadLetterQueue) {
				c.writeToDeadLetter(item.GetQueue(), msg.Data)
			}
		case <-c.closeCh:
			return
		}
	}
}

func (c *Consumer) writeToDeadLetter(subject string, data []byte) {
	if !c.enableDeadLetter {
		return
	}
	_ = c.conn.Publish(c.deadLetterQueue, data)
}

func (c *Consumer) Close() error {
	c.once.Do(func() { close(c.closeCh) })
	c.wg.Wait()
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

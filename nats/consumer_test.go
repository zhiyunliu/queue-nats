package nats

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	gnat "github.com/nats-io/nats.go"
	cmap "github.com/orcaman/concurrent-map/v2"
	"github.com/zhiyunliu/glue/metadata"
	"github.com/zhiyunliu/glue/queue"
)

// testTask is a minimal queue.TaskInfo implementation for tests.
type testTask struct {
	queueName   string
	concurrency int
}

func (t *testTask) GetQueue() string          { return t.queueName }
func (t *testTask) GetConcurrency() int       { return t.concurrency }
func (t *testTask) GetVisibilityTimeout() int { return 0 }
func (t *testTask) GetBufferSize() int        { return 0 }
func (t *testTask) GetDisableRetry() bool     { return false }
func (t *testTask) GetMsgLastId() string      { return "" }
func (t *testTask) GetMeta() metadata.Metadata { return nil }

// buildConsumer creates a Consumer ready to use without going through config.
func buildConsumer(nc *gnat.Conn, group string) *Consumer {
	return &Consumer{
		proto:      Proto,
		configName: "test",
		groupName:  group,
		conn:       nc,
		queues:     cmap.New[*QueueItem](),
		closeCh:    make(chan struct{}),
	}
}

func TestConsumer_ServerURL(t *testing.T) {
	c := buildConsumer(nil, "g")
	if c.ServerURL() == "" {
		t.Fatal("empty ServerURL")
	}
}

func TestConsumer_Consume_EmptyQueue(t *testing.T) {
	nc := dialDefault(t)
	defer nc.Close()
	c := buildConsumer(nc, "test-group")

	if err := c.Consume(&testTask{queueName: ""}, func(queue.IMQCMessage) {}); err == nil {
		t.Fatal("expected error for empty queue name")
	}
}

func TestConsumer_Consume_NilCallback(t *testing.T) {
	nc := dialDefault(t)
	defer nc.Close()
	c := buildConsumer(nc, "test-group")

	if err := c.Consume(&testTask{queueName: "some.queue"}, nil); err == nil {
		t.Fatal("expected error for nil callback")
	}
}

func TestConsumer_StartAndReceive(t *testing.T) {
	nc := dialDefault(t)
	defer nc.Close()

	subject := "test.consumer.recv"
	var received int32

	c := buildConsumer(nc, "test-group-recv")
	if err := c.Consume(&testTask{queueName: subject, concurrency: 2}, func(m queue.IMQCMessage) {
		atomic.AddInt32(&received, 1)
		_ = m.Ack()
	}); err != nil {
		t.Fatalf("Consume: %v", err)
	}

	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Close()

	// Give subscriptions time to register.
	time.Sleep(150 * time.Millisecond)

	const count = 3
	pub := newTestProducer(nc)
	for i := 0; i < count; i++ {
		msg := queue.NewMsg(map[string]interface{}{"i": i})
		if err := pub.Push(context.Background(), subject, msg); err != nil {
			t.Fatalf("push %d: %v", i, err)
		}
	}
	_ = nc.Flush()

	deadline := time.After(5 * time.Second)
	for atomic.LoadInt32(&received) < count {
		select {
		case <-deadline:
			t.Fatalf("timeout: received %d/%d", atomic.LoadInt32(&received), count)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func TestConsumer_Unconsume(t *testing.T) {
	nc := dialDefault(t)
	defer nc.Close()

	subject := "test.consumer.unconsume"
	var received int32

	c := buildConsumer(nc, "test-group-unconsume")
	_ = c.Consume(&testTask{queueName: subject, concurrency: 1}, func(m queue.IMQCMessage) {
		atomic.AddInt32(&received, 1)
	})
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	time.Sleep(150 * time.Millisecond)

	c.Unconsume(subject)
	_ = nc.Flush()
	time.Sleep(100 * time.Millisecond)

	before := atomic.LoadInt32(&received)

	msg := queue.NewMsg("post-unconsume")
	data, _ := msg.MarshalBinary()
	_ = nc.Publish(subject, data)
	_ = nc.Flush()

	time.Sleep(300 * time.Millisecond)
	after := atomic.LoadInt32(&received)

	if after > before {
		t.Errorf("received %d messages after Unconsume", after-before)
	}
	_ = c.Close()
}

func TestConsumer_NackRecordedError(t *testing.T) {
	nc := dialDefault(t)
	defer nc.Close()

	subject := "test.consumer.nack"
	nacked := make(chan error, 1)
	sentinelErr := errors.New("intentional nack error")

	c := buildConsumer(nc, "test-group-nack")
	_ = c.Consume(&testTask{queueName: subject, concurrency: 1}, func(m queue.IMQCMessage) {
		nacked <- m.Nack(sentinelErr)
	})
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Close()
	time.Sleep(150 * time.Millisecond)

	msg := queue.NewMsg("nack-me")
	data, _ := msg.MarshalBinary()
	_ = nc.Publish(subject, data)
	_ = nc.Flush()

	select {
	case err := <-nacked:
		if err != nil {
			t.Fatalf("Nack returned unexpected error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for nack")
	}
}

func TestConsumer_Close_Idempotent(t *testing.T) {
	nc := dialDefault(t)
	defer nc.Close()
	c := buildConsumer(nc, "test-group-close")
	if err := c.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

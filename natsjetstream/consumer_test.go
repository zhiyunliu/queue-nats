package natsjetstream

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	gnat "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	cmap "github.com/orcaman/concurrent-map/v2"
	"github.com/zhiyunliu/glue/metadata"
	"github.com/zhiyunliu/glue/queue"
)

// testTask is a minimal queue.TaskInfo for tests.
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
func buildConsumer(nc *gnat.Conn, js jetstream.JetStream, group string) *Consumer {
	return &Consumer{
		proto:      Proto,
		configName: "test",
		groupName:  group,
		conn:       nc,
		js:         js,
		queues:     cmap.New[*QueueItem](),
		closeCh:    make(chan struct{}),
	}
}

func TestConsumer_ServerURL(t *testing.T) {
	c := buildConsumer(nil, nil, "g")
	if c.ServerURL() == "" {
		t.Fatal("empty ServerURL")
	}
}

func TestConsumer_Consume_EmptyQueue(t *testing.T) {
	nc, js := dialDefault(t)
	defer nc.Close()
	c := buildConsumer(nc, js, "test-group")

	if err := c.Consume(&testTask{queueName: ""}, func(queue.IMQCMessage) {}); err == nil {
		t.Fatal("expected error for empty queue name")
	}
}

func TestConsumer_Consume_NilCallback(t *testing.T) {
	nc, js := dialDefault(t)
	defer nc.Close()
	c := buildConsumer(nc, js, "test-group")

	if err := c.Consume(&testTask{queueName: "some.queue"}, nil); err == nil {
		t.Fatal("expected error for nil callback")
	}
}

func TestConsumer_StartAndReceive(t *testing.T) {
	nc, js := dialDefault(t)
	defer nc.Close()

	subject := "test.js.consumer.recv"
	ensureTestStream(t, js, subject)

	var received int32
	c := buildConsumer(nc, js, "test-group-recv")
	if err := c.Consume(&testTask{queueName: subject, concurrency: 5}, func(m queue.IMQCMessage) {
		atomic.AddInt32(&received, 1)
		_ = m.Ack()
	}); err != nil {
		t.Fatalf("Consume: %v", err)
	}
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Close()

	// Give the consumer time to initialize.
	time.Sleep(300 * time.Millisecond)

	const count = 3
	p := newTestProducer(nc, js)
	for i := 0; i < count; i++ {
		msg := queue.NewMsg(map[string]interface{}{"i": i})
		if err := p.Push(context.Background(), subject, msg); err != nil {
			t.Fatalf("push %d: %v", i, err)
		}
	}

	deadline := time.After(10 * time.Second)
	for atomic.LoadInt32(&received) < count {
		select {
		case <-deadline:
			t.Fatalf("timeout: received %d/%d", atomic.LoadInt32(&received), count)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func TestConsumer_Ack(t *testing.T) {
	nc, js := dialDefault(t)
	defer nc.Close()

	subject := "test.js.consumer.ack"
	ensureTestStream(t, js, subject)

	ackResult := make(chan error, 1)
	c := buildConsumer(nc, js, "test-group-ack")
	_ = c.Consume(&testTask{queueName: subject, concurrency: 1}, func(m queue.IMQCMessage) {
		ackResult <- m.Ack()
	})
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Close()
	time.Sleep(300 * time.Millisecond)

	msg := queue.NewMsg("ack-test")
	p := newTestProducer(nc, js)
	if err := p.Push(context.Background(), subject, msg); err != nil {
		t.Fatalf("push: %v", err)
	}

	select {
	case err := <-ackResult:
		if err != nil {
			t.Fatalf("Ack returned error: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for ack")
	}
}

func TestConsumer_Nack(t *testing.T) {
	nc, js := dialDefault(t)
	defer nc.Close()

	subject := "test.js.consumer.nack"
	ensureTestStream(t, js, subject)

	nackResult := make(chan error, 1)
	sentinelErr := errors.New("nack error")
	c := buildConsumer(nc, js, "test-group-nack")
	_ = c.Consume(&testTask{queueName: subject, concurrency: 1}, func(m queue.IMQCMessage) {
		select {
		case nackResult <- m.Nack(sentinelErr):
		default:
		}
	})
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Close()
	time.Sleep(300 * time.Millisecond)

	msg := queue.NewMsg("nack-test")
	p := newTestProducer(nc, js)
	if err := p.Push(context.Background(), subject, msg); err != nil {
		t.Fatalf("push: %v", err)
	}

	select {
	case err := <-nackResult:
		// Nack returns the error from msg.Nak() which should be nil on success.
		if err != nil {
			t.Logf("Nack returned (expected for redelivery): %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for nack callback")
	}
}

func TestConsumer_MessageId(t *testing.T) {
	nc, js := dialDefault(t)
	defer nc.Close()

	subject := "test.js.consumer.msgid"
	ensureTestStream(t, js, subject)

	msgIds := make(chan string, 1)
	c := buildConsumer(nc, js, "test-group-msgid")
	_ = c.Consume(&testTask{queueName: subject, concurrency: 1}, func(m queue.IMQCMessage) {
		msgIds <- m.MessageId()
		_ = m.Ack()
	})
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Close()
	time.Sleep(300 * time.Millisecond)

	// Publish with explicit message ID header.
	data, _ := queue.NewMsg("id-test").MarshalBinary()
	_, err := js.PublishMsg(context.Background(), &gnat.Msg{
		Subject: subject,
		Data:    data,
		Header:  gnat.Header{jetstream.MsgIDHeader: []string{"my-unique-id"}},
	})
	if err != nil {
		t.Fatalf("publish with ID: %v", err)
	}

	select {
	case id := <-msgIds:
		if id != "my-unique-id" {
			t.Errorf("expected MessageId=%q, got %q", "my-unique-id", id)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for message")
	}
}

func TestConsumer_RetryCount(t *testing.T) {
	nc, js := dialDefault(t)
	defer nc.Close()

	subject := "test.js.consumer.retry"
	ensureTestStream(t, js, subject)

	// First delivery → RetryCount = 0; Nak triggers redelivery → RetryCount > 0.
	deliveries := make(chan int64, 5)
	c := buildConsumer(nc, js, "test-group-retry")
	_ = c.Consume(&testTask{queueName: subject, concurrency: 1}, func(m queue.IMQCMessage) {
		rc := m.RetryCount()
		deliveries <- rc
		if rc == 0 {
			_ = m.Nack(errors.New("forcing retry"))
		} else {
			_ = m.Ack()
		}
	})
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Close()
	time.Sleep(300 * time.Millisecond)

	msg := queue.NewMsg("retry-test")
	p := newTestProducer(nc, js)
	if err := p.Push(context.Background(), subject, msg); err != nil {
		t.Fatalf("push: %v", err)
	}

	// Expect at least two deliveries.
	timeout := time.After(15 * time.Second)
	var first, second int64
	select {
	case first = <-deliveries:
	case <-timeout:
		t.Fatal("timeout waiting for first delivery")
	}
	select {
	case second = <-deliveries:
	case <-timeout:
		t.Fatal("timeout waiting for second delivery (retry)")
	}

	if first != 0 {
		t.Errorf("first delivery RetryCount want 0, got %d", first)
	}
	if second < 1 {
		t.Errorf("retry delivery RetryCount want ≥1, got %d", second)
	}
}

func TestConsumer_GetMessage(t *testing.T) {
	nc, js := dialDefault(t)
	defer nc.Close()

	subject := "test.js.consumer.getmsg"
	ensureTestStream(t, js, subject)

	got := make(chan queue.Message, 1)
	c := buildConsumer(nc, js, "test-group-getmsg")
	_ = c.Consume(&testTask{queueName: subject, concurrency: 1}, func(m queue.IMQCMessage) {
		got <- m.GetMessage()
		_ = m.Ack()
	})
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Close()
	time.Sleep(300 * time.Millisecond)

	payload := map[string]interface{}{"key": "value"}
	msg := queue.NewMsg(payload)
	p := newTestProducer(nc, js)
	if err := p.Push(context.Background(), subject, msg); err != nil {
		t.Fatalf("push: %v", err)
	}

	select {
	case m := <-got:
		if m == nil {
			t.Fatal("GetMessage returned nil")
		}
		if len(m.Body()) == 0 {
			t.Fatal("expected non-empty body")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timeout")
	}
}

func TestConsumer_Close_Idempotent(t *testing.T) {
	nc, js := dialDefault(t)
	defer nc.Close()
	c := buildConsumer(nc, js, "test-group-close")
	if err := c.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestConsumer_Unconsume(t *testing.T) {
	nc, js := dialDefault(t)
	defer nc.Close()

	subject := "test.js.consumer.unconsume"
	ensureTestStream(t, js, subject)

	var received int32
	c := buildConsumer(nc, js, "test-group-unconsume")
	_ = c.Consume(&testTask{queueName: subject, concurrency: 1}, func(m queue.IMQCMessage) {
		atomic.AddInt32(&received, 1)
		_ = m.Ack()
	})
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	time.Sleep(300 * time.Millisecond)

	c.Unconsume(subject)

	before := atomic.LoadInt32(&received)

	msg := queue.NewMsg("post-unconsume")
	p := newTestProducer(nc, js)
	_ = p.Push(context.Background(), subject, msg)

	time.Sleep(500 * time.Millisecond)
	after := atomic.LoadInt32(&received)

	if after > before {
		t.Errorf("received %d messages after Unconsume", after-before)
	}
	_ = c.Close()
}

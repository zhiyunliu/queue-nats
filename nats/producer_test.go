package nats

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	gnat "github.com/nats-io/nats.go"
	"github.com/zhiyunliu/glue/queue"
)

// dialDefault connects to the default NATS server, skipping the test if unavailable.
func dialDefault(t *testing.T) *gnat.Conn {
	t.Helper()
	nc, err := gnat.Connect(gnat.DefaultURL, gnat.Timeout(2*time.Second))
	if err != nil {
		t.Skipf("NATS server not available at %s: %v", gnat.DefaultURL, err)
	}
	return nc
}

// newTestProducer creates a Producer directly from a live connection.
func newTestProducer(nc *gnat.Conn) *Producer {
	return &Producer{
		conn:          nc,
		closeChan:     make(chan struct{}),
		delayQueueMap: &sync.Map{},
		opts:          &ProducerOptions{DelayInterval: 1},
	}
}

// mustMsg creates a queue.Message, failing the test on error.
func mustMsg(t *testing.T, obj interface{}) queue.Message {
	t.Helper()
	msg, err := queue.NewMsg(obj)
	if err != nil {
		t.Fatalf("queue.NewMsg: %v", err)
	}
	return msg
}

func TestProducer_Name(t *testing.T) {
	nc := dialDefault(t)
	defer nc.Close()
	p := newTestProducer(nc)
	if p.Name() != Proto {
		t.Fatalf("expected Name()=%q, got %q", Proto, p.Name())
	}
}

func TestProducer_Push(t *testing.T) {
	nc := dialDefault(t)
	defer nc.Close()

	p := newTestProducer(nc)
	defer p.Close()

	received := make(chan []byte, 1)
	sub, err := nc.Subscribe("test.producer.push", func(m *gnat.Msg) {
		received <- m.Data
	})
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer sub.Unsubscribe()
	_ = nc.Flush()

	msg := mustMsg(t, map[string]interface{}{"hello": "world"})
	if err := p.Push(context.Background(), "test.producer.push", msg); err != nil {
		t.Fatalf("Push: %v", err)
	}

	select {
	case data := <-received:
		var item queue.MsgItem
		if err := json.Unmarshal(data, &item); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if len(item.BodyBytes) == 0 {
			t.Fatal("expected non-empty body")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for message")
	}
}

func TestProducer_BatchPush(t *testing.T) {
	nc := dialDefault(t)
	defer nc.Close()

	p := newTestProducer(nc)
	defer p.Close()

	const count = 5
	received := make(chan []byte, count)
	sub, err := nc.Subscribe("test.producer.batch", func(m *gnat.Msg) {
		received <- m.Data
	})
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer sub.Unsubscribe()
	_ = nc.Flush()

	msgs := make([]queue.Message, count)
	for i := range msgs {
		msgs[i] = mustMsg(t, map[string]interface{}{"index": i})
	}

	if err := p.BatchPush(context.Background(), "test.producer.batch", msgs...); err != nil {
		t.Fatalf("BatchPush: %v", err)
	}

	timeout := time.After(5 * time.Second)
	got := 0
	for got < count {
		select {
		case <-received:
			got++
		case <-timeout:
			t.Fatalf("timeout: received %d/%d messages", got, count)
		}
	}
}

func TestProducer_DelayPush_NoDelay(t *testing.T) {
	nc := dialDefault(t)
	defer nc.Close()

	p := newTestProducer(nc)
	defer p.Close()

	received := make(chan []byte, 1)
	sub, err := nc.Subscribe("test.producer.delay0", func(m *gnat.Msg) {
		received <- m.Data
	})
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer sub.Unsubscribe()
	_ = nc.Flush()

	msg := mustMsg(t, "immediate delivery")
	if err := p.DelayPush(context.Background(), "test.producer.delay0", msg, 0); err != nil {
		t.Fatalf("DelayPush: %v", err)
	}

	select {
	case <-received:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for immediate message")
	}
}

func TestProducer_DelayPush_WithDelay(t *testing.T) {
	nc := dialDefault(t)
	defer nc.Close()

	p := newTestProducer(nc)
	defer p.Close()

	received := make(chan struct{}, 1)
	sub, err := nc.Subscribe("test.producer.delay2", func(m *gnat.Msg) {
		received <- struct{}{}
	})
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer sub.Unsubscribe()
	_ = nc.Flush()

	msg := mustMsg(t, "delayed message")
	start := time.Now()
	if err := p.DelayPush(context.Background(), "test.producer.delay2", msg, 2); err != nil {
		t.Fatalf("DelayPush: %v", err)
	}

	select {
	case <-received:
		if elapsed := time.Since(start); elapsed < 1500*time.Millisecond {
			t.Errorf("expected delay ≥1.5s, got %v", elapsed)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for delayed message")
	}
}

func TestProducer_Close(t *testing.T) {
	nc := dialDefault(t)
	defer nc.Close()

	p := newTestProducer(nc)
	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

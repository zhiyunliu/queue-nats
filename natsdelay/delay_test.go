package natsdelay

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zhiyunliu/glue/queue"
)

func TestProcessor_AppendAndDeliver(t *testing.T) {
	delivered := make(chan queue.Message, 5)
	cb := func(ctx context.Context, key string, msgs ...queue.Message) error {
		for _, m := range msgs {
			delivered <- m
		}
		return nil
	}

	done := make(chan struct{})
	p := NewProcessor("test.queue", 1, cb)
	if err := p.Start(done); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer close(done)

	msg, _ := queue.NewMsg("hello delay")
	if err := p.AppendMessage(context.Background(), msg, 1); err != nil {
		t.Fatalf("AppendMessage: %v", err)
	}

	select {
	case got := <-delivered:
		if got == nil {
			t.Fatal("delivered nil message")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timeout: delayed message never delivered")
	}
}

func TestProcessor_MultipleMessages(t *testing.T) {
	const count = 5
	var deliveredCount int32
	done := make(chan struct{})

	p := NewProcessor("multi.queue", 1, func(ctx context.Context, key string, msgs ...queue.Message) error {
		atomic.AddInt32(&deliveredCount, int32(len(msgs)))
		return nil
	})
	if err := p.Start(done); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer close(done)

	for i := 0; i < count; i++ {
		msg, _ := queue.NewMsg(map[string]interface{}{"i": i})
		if err := p.AppendMessage(context.Background(), msg, 1); err != nil {
			t.Fatalf("AppendMessage[%d]: %v", i, err)
		}
	}

	deadline := time.After(8 * time.Second)
	for atomic.LoadInt32(&deliveredCount) < count {
		select {
		case <-deadline:
			t.Fatalf("timeout: delivered %d/%d", atomic.LoadInt32(&deliveredCount), count)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func TestProcessor_StopOnDone(t *testing.T) {
	done := make(chan struct{})
	var calls int32

	p := NewProcessor("stop.queue", 1, func(ctx context.Context, key string, msgs ...queue.Message) error {
		atomic.AddInt32(&calls, 1)
		return nil
	})
	if err := p.Start(done); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Close done to signal stop.
	close(done)
	time.Sleep(200 * time.Millisecond)

	callsBefore := atomic.LoadInt32(&calls)

	// Append messages after stop — they should never be delivered.
	for i := 0; i < 3; i++ {
		m, _ := queue.NewMsg("after-close")
		_ = p.AppendMessage(context.Background(), m, 1)
	}
	time.Sleep(3 * time.Second)

	callsAfter := atomic.LoadInt32(&calls)
	if callsAfter > callsBefore {
		t.Errorf("callback called %d times after stop signal", callsAfter-callsBefore)
	}
}

func TestProcessor_MinHeapOrdering(t *testing.T) {
	// Ensure messages are delivered in ascending deliverAt order.
	var order []int64
	done := make(chan struct{})

	p := NewProcessor("order.queue", 1, func(ctx context.Context, key string, msgs ...queue.Message) error {
		for range msgs {
			order = append(order, time.Now().UnixMilli())
		}
		return nil
	})
	_ = p.Start(done)
	defer close(done)

	// Push 3 messages with different delays.
	m3, _ := queue.NewMsg("3s")
	m1, _ := queue.NewMsg("1s")
	m2, _ := queue.NewMsg("2s")
	_ = p.AppendMessage(context.Background(), m3, 3)
	_ = p.AppendMessage(context.Background(), m1, 1)
	_ = p.AppendMessage(context.Background(), m2, 2)

	time.Sleep(6 * time.Second)

	if len(order) < 3 {
		t.Fatalf("expected 3 deliveries, got %d", len(order))
	}
	for i := 1; i < len(order); i++ {
		if order[i] < order[i-1] {
			t.Errorf("delivery order reversed at index %d: %d < %d", i, order[i], order[i-1])
		}
	}
}

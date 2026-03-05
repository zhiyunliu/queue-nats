package natsjetstream

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	gnat "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/zhiyunliu/glue/queue"
)

// dialDefault connects to a NATS server with JetStream; skips if unavailable.
func dialDefault(t *testing.T) (*gnat.Conn, jetstream.JetStream) {
	t.Helper()
	nc, err := gnat.Connect(gnat.DefaultURL, gnat.Timeout(2*time.Second))
	if err != nil {
		t.Skipf("NATS server not available at %s: %v", gnat.DefaultURL, err)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		t.Skipf("JetStream not available: %v", err)
	}
	return nc, js
}

// ensureTestStream creates a stream for the given subject if needed.
func ensureTestStream(t *testing.T, js jetstream.JetStream, subject string) {
	t.Helper()
	ctx := context.Background()
	streamName := subjectToStreamName(subject)
	_, err := js.Stream(ctx, streamName)
	if err == nil {
		return
	}
	_, err = js.CreateStream(ctx, jetstream.StreamConfig{
		Name:     streamName,
		Subjects: []string{subject},
	})
	if err != nil {
		t.Fatalf("create stream for %s: %v", subject, err)
	}
	t.Cleanup(func() {
		_ = js.DeleteStream(ctx, streamName)
	})
}

// newTestProducer creates a Producer directly from live connections.
func newTestProducer(nc *gnat.Conn, js jetstream.JetStream) *Producer {
	return &Producer{
		conn:          nc,
		js:            js,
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
	nc, js := dialDefault(t)
	defer nc.Close()
	p := newTestProducer(nc, js)
	if p.Name() != Proto {
		t.Fatalf("expected Name()=%q, got %q", Proto, p.Name())
	}
}

func TestProducer_Push(t *testing.T) {
	nc, js := dialDefault(t)
	defer nc.Close()

	subject := "test.js.push"
	ensureTestStream(t, js, subject)

	p := newTestProducer(nc, js)
	defer p.Close()

	msg := mustMsg(t, map[string]interface{}{"hello": "world"})
	if err := p.Push(context.Background(), subject, msg); err != nil {
		t.Fatalf("Push: %v", err)
	}

	// Verify message landed in the stream.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	streamName := subjectToStreamName(subject)
	stream, err := js.Stream(ctx, streamName)
	if err != nil {
		t.Fatalf("get stream: %v", err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	if info.State.Msgs == 0 {
		t.Fatal("expected at least one message in stream")
	}
}

func TestProducer_BatchPush(t *testing.T) {
	nc, js := dialDefault(t)
	defer nc.Close()

	subject := "test.js.batch"
	ensureTestStream(t, js, subject)

	p := newTestProducer(nc, js)
	defer p.Close()

	const count = 5
	msgs := make([]queue.Message, count)
	for i := range msgs {
		msgs[i] = mustMsg(t, map[string]interface{}{"index": i})
	}

	if err := p.BatchPush(context.Background(), subject, msgs...); err != nil {
		t.Fatalf("BatchPush: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	streamName := subjectToStreamName(subject)
	stream, _ := js.Stream(ctx, streamName)
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	if int(info.State.Msgs) < count {
		t.Fatalf("expected %d messages, got %d", count, info.State.Msgs)
	}
}

func TestProducer_Push_MessageEncoding(t *testing.T) {
	nc, js := dialDefault(t)
	defer nc.Close()

	subject := "test.js.encoding"
	ensureTestStream(t, js, subject)

	p := newTestProducer(nc, js)
	defer p.Close()

	type payload struct {
		Name  string `json:"name"`
		Value int    `json:"value"`
	}
	msg := mustMsg(t, payload{Name: "test", Value: 42})
	if err := p.Push(context.Background(), subject, msg); err != nil {
		t.Fatalf("Push: %v", err)
	}

	// Consume the message directly from the stream to verify encoding.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	streamName := subjectToStreamName(subject)
	stream, _ := js.Stream(ctx, streamName)
	rawMsg, err := stream.GetLastMsgForSubject(ctx, subject)
	if err != nil {
		t.Fatalf("get last msg: %v", err)
	}

	var item queue.MsgItem
	if err := json.Unmarshal(rawMsg.Data, &item); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(item.BodyBytes) == 0 {
		t.Fatal("expected non-empty body")
	}
}

func TestProducer_DelayPush_NoDelay(t *testing.T) {
	nc, js := dialDefault(t)
	defer nc.Close()

	subject := "test.js.delay0"
	ensureTestStream(t, js, subject)

	p := newTestProducer(nc, js)
	defer p.Close()

	msg := mustMsg(t, "immediate")
	if err := p.DelayPush(context.Background(), subject, msg, 0); err != nil {
		t.Fatalf("DelayPush: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	streamName := subjectToStreamName(subject)
	stream, _ := js.Stream(ctx, streamName)
	info, _ := stream.Info(ctx)
	if info.State.Msgs == 0 {
		t.Fatal("expected message in stream for delay=0")
	}
}

func TestProducer_DelayPush_WithDelay(t *testing.T) {
	nc, js := dialDefault(t)
	defer nc.Close()

	subject := "test.js.delay2"
	ensureTestStream(t, js, subject)

	p := newTestProducer(nc, js)
	defer p.Close()

	received := make(chan struct{}, 1)
	// Subscribe directly to the NATS subject to detect delivery.
	sub, err := nc.Subscribe(subject, func(_ *gnat.Msg) {
		select {
		case received <- struct{}{}:
		default:
		}
	})
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer sub.Unsubscribe()

	msg := mustMsg(t, "delayed")
	start := time.Now()
	if err := p.DelayPush(context.Background(), subject, msg, 2); err != nil {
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

func TestProducer_Close_Idempotent(t *testing.T) {
	nc, js := dialDefault(t)
	defer nc.Close()

	p := newTestProducer(nc, js)
	if err := p.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

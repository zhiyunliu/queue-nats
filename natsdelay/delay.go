// Package natsdelay provides an in-memory heap-backed delay queue engine
// shared by the nats and natsjetstream sub-packages.
package natsdelay

import (
	"container/heap"
	"context"
	"sync"
	"time"

	"github.com/zhiyunliu/glue/log"
	"github.com/zhiyunliu/glue/queue"
)

// delayItem represents a single scheduled message.
type delayItem struct {
	msg       queue.Message
	deliverAt int64
	index     int
}

// delayHeap implements heap.Interface (min-heap ordered by deliverAt).
type delayHeap []*delayItem

func (h delayHeap) Len() int           { return len(h) }
func (h delayHeap) Less(i, j int) bool { return h[i].deliverAt < h[j].deliverAt }
func (h delayHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}

func (h *delayHeap) Push(x interface{}) {
	item := x.(*delayItem)
	item.index = len(*h)
	*h = append(*h, item)
}

func (h *delayHeap) Pop() interface{} {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	item.index = -1
	*h = old[:n-1]
	return item
}

// delayProcess is the concrete DelayProcessor implementation.
type delayProcess struct {
	mu            sync.Mutex
	h             delayHeap
	orgQueue      string
	callback      queue.DelayCallback
	delayInterval int
}

// NewProcessor returns a DelayProcessor backed by an in-memory heap.
// delayInterval controls the polling period (seconds).
func NewProcessor(orgQueue string, delayInterval int, callback queue.DelayCallback) queue.DelayProcessor {
	p := &delayProcess{
		orgQueue:      orgQueue,
		callback:      callback,
		delayInterval: delayInterval,
	}
	heap.Init(&p.h)
	return p
}

func (p *delayProcess) Start(done chan struct{}) error {
	go func() {
		interval := time.Duration(p.delayInterval) * time.Second
		if interval <= 0 {
			interval = 2 * time.Second
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				msgs := p.popDue()
				if len(msgs) == 0 {
					continue
				}
				if err := p.callback(context.Background(), p.orgQueue, msgs...); err != nil {
					log.Errorf("natsdelay: queue=%s callback error: %v", p.orgQueue, err)
				}
			}
		}
	}()
	return nil
}

func (p *delayProcess) AppendMessage(ctx context.Context, msg queue.Message, delaySeconds int64) error {
	item := &delayItem{
		msg:       msg,
		deliverAt: time.Now().Unix() + delaySeconds,
	}
	p.mu.Lock()
	heap.Push(&p.h, item)
	p.mu.Unlock()
	return nil
}

// popDue removes and returns all messages whose delivery time has arrived.
func (p *delayProcess) popDue() []queue.Message {
	now := time.Now().Unix()
	p.mu.Lock()
	defer p.mu.Unlock()
	var msgs []queue.Message
	for p.h.Len() > 0 && p.h[0].deliverAt <= now {
		item := heap.Pop(&p.h).(*delayItem)
		msgs = append(msgs, item.msg)
	}
	return msgs
}

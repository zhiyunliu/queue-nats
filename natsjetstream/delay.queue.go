package natsjetstream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/zhiyunliu/glue/log"
	"github.com/zhiyunliu/glue/queue"
	"github.com/zhiyunliu/golibs/xtypes"
)

const delayBucketPrefix = "GLUE-DELAY"

// jsDelayProcessor implements queue.DelayProcessor using JetStream KV as the
// persistent backing store.  Each delayed message is stored as a KV entry whose
// key encodes the delivery Unix timestamp; a background goroutine polls the
// bucket and publishes due messages to the original subject.
type jsDelayProcessor struct {
	kv            jetstream.KeyValue
	orgQueue      string
	callback      queue.DelayCallback
	delayInterval int
}

// newJSDelayProcessor creates (or binds to an existing) JetStream KV bucket
// dedicated to the given subject and returns a ready-to-use DelayProcessor.
func newJSDelayProcessor(
	js jetstream.JetStream,
	orgQueue string,
	delayInterval int,
	callback queue.DelayCallback,
) (queue.DelayProcessor, error) {
	kv, err := js.CreateOrUpdateKeyValue(context.Background(), jetstream.KeyValueConfig{
		Bucket:      kvBucketName(orgQueue),
		Description: "glue delay queue: " + orgQueue,
	})
	if err != nil {
		return nil, fmt.Errorf("natsjetstream delay: create kv bucket for %s: %w", orgQueue, err)
	}
	return &jsDelayProcessor{
		kv:            kv,
		orgQueue:      orgQueue,
		callback:      callback,
		delayInterval: delayInterval,
	}, nil
}

// Start launches the background polling goroutine.  It returns immediately.
func (p *jsDelayProcessor) Start(done chan struct{}) error {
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
				if err := p.processDue(); err != nil {
					log.Errorf("natsjetstream delay: queue=%s: %v", p.orgQueue, err)
				}
			}
		}
	}()
	return nil
}

// AppendMessage serialises msg and stores it in the KV bucket under a key that
// encodes the delivery time.  The entry survives process restarts.
func (p *jsDelayProcessor) AppendMessage(ctx context.Context, msg queue.Message, delaySeconds int64) error {
	data, err := msg.MarshalBinary()
	if err != nil {
		return err
	}
	deliverAt := time.Now().Unix() + delaySeconds
	// Key format: "<20-digit-unix-ts>_<hex-counter>"
	// Zero-padded timestamp keeps keys lexicographically sortable.
	key := fmt.Sprintf("%020d_%s", deliverAt, nextDelayID())
	_, err = p.kv.Put(ctx, key, data)
	return err
}

// processDue fetches all KV entries whose delivery time has elapsed, publishes
// them via the callback, and removes them from the bucket.
func (p *jsDelayProcessor) processDue() error {
	ctx := context.Background()

	keys, err := p.kv.Keys(ctx)
	if err != nil {
		if errors.Is(err, jetstream.ErrNoKeysFound) {
			return nil
		}
		return fmt.Errorf("list keys: %w", err)
	}

	now := time.Now().Unix()
	var msgs []queue.Message
	var dueKeys []string

	for _, key := range keys {
		if deliverAtFromKey(key) > now {
			continue
		}
		entry, err := p.kv.Get(ctx, key)
		if err != nil {
			continue
		}
		msgItem := &queue.MsgItem{HeaderMap: make(xtypes.SMap)}
		if jsonErr := json.Unmarshal(entry.Value(), msgItem); jsonErr != nil {
			log.Errorf("natsjetstream delay: queue=%s corrupt entry key=%s: %v", p.orgQueue, key, jsonErr)
			_ = p.kv.Delete(ctx, key)
			continue
		}
		// Preserve original bytes so MarshalBinary() is a cheap no-op.
		msgItem.ItemBytes = entry.Value()
		msgs = append(msgs, msgItem)
		dueKeys = append(dueKeys, key)
	}

	if len(msgs) == 0 {
		return nil
	}

	if err := p.callback(ctx, p.orgQueue, msgs...); err != nil {
		return fmt.Errorf("deliver: %w", err)
	}
	for _, key := range dueKeys {
		_ = p.kv.Delete(ctx, key)
	}
	return nil
}

// ── Producer helpers ─────────────────────────────────────────────────────────

// appendDelay resolves (or lazily creates) the jsDelayProcessor for orgQueue
// and delegates to AppendMessage.
func (p *Producer) appendDelay(ctx context.Context, orgQueue string, msg queue.Message, delaySeconds int64) error {
	tmp, ok := p.delayQueueMap.Load(orgQueue)
	if !ok {
		processor, err := newJSDelayProcessor(p.js, orgQueue, p.opts.DelayInterval, p.BatchPush)
		if err != nil {
			return err
		}
		actual, loaded := p.delayQueueMap.LoadOrStore(orgQueue, processor)
		if !loaded {
			// We won the race: start our processor.
			_ = processor.Start(p.closeChan)
		}
		// If we lost the race, our processor is silently discarded;
		// CreateOrUpdateKeyValue is idempotent, so no harm is done.
		tmp = actual
	}
	return tmp.(queue.DelayProcessor).AppendMessage(ctx, msg, delaySeconds)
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

// ── Helpers ──────────────────────────────────────────────────────────────────

// kvBucketName converts a NATS subject to a valid JetStream KV bucket name.
// Valid chars for bucket names: [a-zA-Z0-9_-], max 256 chars.
func kvBucketName(subject string) string {
	safe := strings.NewReplacer(".", "-", "*", "x", ">", "x", " ", "-").Replace(subject)
	name := delayBucketPrefix + "-" + safe
	if len(name) > 256 {
		name = name[:256]
	}
	return name
}

// deliverAtFromKey extracts the Unix timestamp from the key prefix.
// Key format: "<20-digit-ts>_<hex-id>"
func deliverAtFromKey(key string) int64 {
	idx := strings.IndexByte(key, '_')
	if idx < 0 {
		return 0
	}
	ts, _ := strconv.ParseInt(key[:idx], 10, 64)
	return ts
}

var _delayIDCounter uint64

// nextDelayID returns a monotonically increasing hex string used as the unique
// suffix in delay-bucket keys.
func nextDelayID() string {
	n := atomic.AddUint64(&_delayIDCounter, 1)
	return fmt.Sprintf("%016x", n)
}

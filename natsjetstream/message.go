package natsjetstream

import (
	"encoding/json"
	"fmt"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/zhiyunliu/glue/queue"
	"github.com/zhiyunliu/golibs/xtypes"
)

// jsMessage wraps a JetStream message and implements queue.IMQCMessage.
type jsMessage struct {
	msg    jetstream.Msg
	objMsg queue.Message
	err    error
}

func (m *jsMessage) MessageId() string {
	if h := m.msg.Headers(); h != nil {
		return h.Get(jetstream.MsgIDHeader)
	}
	return ""
}

func (m *jsMessage) RetryCount() int64 {
	meta, err := m.msg.Metadata()
	if err != nil {
		return 0
	}
	delivered := meta.NumDelivered
	if delivered <= 1 {
		return 0
	}
	return int64(delivered - 1)
}

func (m *jsMessage) Ack() error {
	m.err = nil
	return m.msg.Ack()
}

func (m *jsMessage) Nack(err error) error {
	m.err = err
	return m.msg.Nak()
}

func (m *jsMessage) Original() string {
	return string(m.msg.Data())
}

func (m *jsMessage) GetMessage() queue.Message {
	if m.objMsg == nil {
		m.objMsg = newMsgBody(m.msg.Data())
	}
	return m.objMsg
}

func (m *jsMessage) Error() error {
	return m.err
}

func newMsgBody(data []byte) queue.Message {
	if !json.Valid(data) {
		panic(fmt.Errorf("natsjetstream msg data is invalid json: %s", string(data)))
	}
	msgItem := &queue.MsgItem{
		HeaderMap: make(xtypes.SMap),
	}
	_ = json.Unmarshal(data, msgItem)
	return msgItem
}

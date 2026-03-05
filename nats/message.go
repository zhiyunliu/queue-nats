package nats

import (
	"encoding/json"
	"fmt"
	"strconv"

	gnat "github.com/nats-io/nats.go"
	"github.com/zhiyunliu/glue/queue"
	"github.com/zhiyunliu/golibs/bytesconv"
	"github.com/zhiyunliu/golibs/xtypes"
)

type natsMessage struct {
	retryCount int64
	msg        *gnat.Msg
	objMsg     queue.Message
	err        error
}

func (m *natsMessage) MessageId() string {
	if m.msg.Header != nil {
		return m.msg.Header.Get("Nats-Msg-Id")
	}
	return ""
}

func (m *natsMessage) RetryCount() int64 {
	if m.retryCount > 0 {
		return m.retryCount
	}
	rtyCnt := m.GetMessage().Header()["retry_count"]
	if rtyCnt == "" {
		return 0
	}
	val, _ := strconv.ParseInt(rtyCnt, 10, 64)
	m.retryCount = val
	return m.retryCount
}

func (m *natsMessage) Ack() error {
	m.err = nil
	return nil
}

func (m *natsMessage) Nack(err error) error {
	m.err = err
	return nil
}

func (m *natsMessage) Original() string {
	return bytesconv.BytesToString(m.msg.Data)
}

func (m *natsMessage) GetMessage() queue.Message {
	if m.objMsg == nil {
		m.objMsg = newMsgBody(m.msg.Data)
	}
	return m.objMsg
}

func (m *natsMessage) Error() error {
	return m.err
}

func newMsgBody(data []byte) queue.Message {
	if !json.Valid(data) {
		panic(fmt.Errorf("nats msg data is invalid json: %s", string(data)))
	}
	msgItem := &queue.MsgItem{
		HeaderMap: make(xtypes.SMap),
	}
	_ = json.Unmarshal(data, msgItem)
	return msgItem
}

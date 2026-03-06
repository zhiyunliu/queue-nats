package main

import (
	"context"
	"fmt"
	"time"

	"github.com/zhiyunliu/glue"
	gluectx "github.com/zhiyunliu/glue/context"
	"github.com/zhiyunliu/glue/global"
	"github.com/zhiyunliu/glue/server/mqc"
	"github.com/zhiyunliu/glue/transport"
)

var opts []glue.Option

func init() {
	global.AppName = "natsjetstream-basic"

	opts = append(opts, glue.Server(buildMQCServer()))

	opts = append(opts, glue.StartedHook(func(ctx context.Context) error {
		go runProducerDemo(ctx)
		return nil
	}))
}

// buildMQCServer 创建 JetStream MQC 消费者服务器。
//
// JetStream 特性说明：
//   - 消息持久化：消息写入 Stream，消费者宕机后重连时可继续消费。
//   - At-least-once 投递：框架在 handler 返回 nil 时调用 Ack，返回 error 时调用 Nak。
//   - 自动重试：Nak 后由 JetStream 按 ack_wait_seconds 重新投递，重试次数上限为 max_deliver。
//   - 死信队列：超过 max_deliver 次后消息被转发至 deadletter_queue 指定的 subject。
//   - 延迟消息：通过 JetStream KV 持久化存储，进程重启后延迟消息不丢失。
func buildMQCServer() transport.Server {
	srv := mqc.New("mqcserver")

	// 处理 JetStream 订单消息（demo.js.order）
	// 消费者为 Durable Consumer，JetStream 保证 at-least-once 投递。
	srv.Handle("/demo/order", func(ctx gluectx.Context) interface{} {
		var order map[string]interface{}
		if err := ctx.Request().Body().ScanTo(&order); err != nil {
			ctx.Log().Errorf("解析消息体失败: %v", err)
			// 返回 error → 框架调用 Nak，JetStream 将在 ack_wait_seconds 后重新投递
			return err
		}
		fmt.Printf("[消费者] 收到 JetStream 订单消息: %+v\n", order)
		// 返回 nil → 框架调用 Ack，消息从 consumer 中标记为已消费
		return nil
	})

	// 模拟偶发失败并重试（demo.js.order 的另一种演示写法）
	// 实际场景中可根据业务逻辑决定是否重试：
	//   - 临时性错误（网络超时、下游不可用）→ return err  触发重试
	//   - 永久性错误（消息格式非法）→ 记录日志后 return nil，不重试

	// 处理延迟消息（demo.js.delay）
	// 延迟消息通过 JetStream KV 持久化存储，由后台 goroutine 轮询到期后投递。
	// 与 nats-basic 不同，即使服务重启，未到期的延迟消息依然会在指定时间后投递。
	srv.Handle("/demo/delay", func(ctx gluectx.Context) interface{} {
		var msg map[string]interface{}
		if err := ctx.Request().Body().ScanTo(&msg); err != nil {
			ctx.Log().Errorf("解析延迟消息失败: %v", err)
			return err
		}
		fmt.Printf("[消费者] 收到持久化延迟消息（KV 存储）: %+v\n", msg)
		return nil
	})

	// 死信队列处理器（demo.js.deadletter）
	srv.Handle("/demo/deadletter", func(ctx gluectx.Context) interface{} {
		fmt.Printf("[死信队列] 消息超过最大重试次数，已转入死信: %s\n",
			ctx.Request().Body().Bytes())
		return nil
	})

	return srv
}

// runProducerDemo 演示 JetStream 三种发送方式。
func runProducerDemo(ctx context.Context) {
	// 等待消费者完成 Stream / Consumer 的初始化
	time.Sleep(1 * time.Second)

	q := glue.Queue("default")

	fmt.Println("──────────────────────────────────────")
	fmt.Println("【JetStream 生产者演示开始】")

	// ── 1. 普通发送（持久化至 JetStream Stream） ─
	err := q.Send(ctx, "demo.js.order", map[string]interface{}{
		"order_id": "JS-A001",
		"product":  "商品A（JetStream）",
		"amount":   299.0,
		"time":     time.Now().Format(time.RFC3339),
	})
	if err != nil {
		fmt.Printf("[生产者] 普通发送失败: %v\n", err)
	} else {
		fmt.Println("[生产者] 普通消息已发送并持久化 → demo.js.order")
	}

	// ── 2. 批量发送 ──────────────────────────────
	err = q.BatchSend(ctx, "demo.js.order",
		map[string]interface{}{"order_id": "JS-B001", "amount": 50.0},
		map[string]interface{}{"order_id": "JS-B002", "amount": 80.0},
	)
	if err != nil {
		fmt.Printf("[生产者] 批量发送失败: %v\n", err)
	} else {
		fmt.Println("[生产者] 批量消息已发送（2 条）→ demo.js.order")
	}

	// ── 3. 延迟发送（JetStream KV 持久化存储） ───
	// 与 nats-basic 的内存堆不同：
	//   - 消息写入 JetStream KV Bucket（GLUE-DELAY-demo-js-delay）
	//   - 进程重启后延迟消息依然存在，到期后仍会投递
	//   - 后台 goroutine 每 delay_interval 秒轮询 KV，到期则调用 Push 投递
	err = q.DelaySend(ctx, "demo.js.delay", map[string]interface{}{
		"order_id": "JS-C001",
		"note":     "5 秒延迟，通过 JetStream KV 持久化",
		"sent_at":  time.Now().Format(time.RFC3339),
	}, 5)
	if err != nil {
		fmt.Printf("[生产者] 延迟发送失败: %v\n", err)
	} else {
		fmt.Println("[生产者] 延迟消息已写入 KV，将在 5 秒后投递 → demo.js.delay")
	}

	fmt.Println("【JetStream 生产者演示结束，等待消息消费...】")
	fmt.Println("──────────────────────────────────────")
}

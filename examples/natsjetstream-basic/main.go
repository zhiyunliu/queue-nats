// Package main 演示使用 queue-nats/natsjetstream 包（基于 NATS JetStream 的持久化消息队列）。
//
// 运行方式（需先启动支持 JetStream 的 NATS Server）：
//
//	cd examples/natsjetstream-basic
//	go run .
//
// NATS Server 快速启动（Docker，开启 JetStream）：
//
//	docker run -p 4222:4222 nats:latest -js
//
// 配置说明见 config.json。
//
// 与 nats-basic 的主要区别：
//   - 消息持久化到 JetStream Stream，消费者断线重连后可继续消费
//   - 支持 Ack / Nak 语义，框架自动处理重试（最多 max_deliver 次）
//   - 延迟消息通过 JetStream KV 存储，进程重启后延迟不丢失
//   - 需要 NATS Server 启动时携带 -js 参数开启 JetStream 功能
package main

import (
	"github.com/zhiyunliu/glue"
	_ "github.com/zhiyunliu/glue/contrib/metrics/prometheus"
	_ "github.com/zhiyunliu/queue-nats/natsjetstream" // 注册 JetStream 生产者/消费者实现
)

func main() {
	glue.NewApp(opts...).Start()
}

// Package main 演示使用 queue-nats/nats 包（基于 NATS Core 的消息队列）。
//
// 运行方式（需先启动 NATS Server）：
//
//	cd examples/nats-basic
//	go run .
//
// NATS Server 快速启动（Docker）：
//
//	docker run -p 4222:4222 nats:latest
//
// 配置说明见 config.json。
// 延迟消息使用内存最小堆实现，进程重启后延迟消息会丢失；
// 如需持久化延迟，请使用 natsjetstream 示例。
package main

import (
	"github.com/zhiyunliu/glue"
	_ "github.com/zhiyunliu/glue/contrib/metrics/prometheus"
	_ "github.com/zhiyunliu/queue-nats/nats" // 注册 NATS Core 生产者/消费者实现
)

func main() {
	glue.NewApp(opts...).Start()
}

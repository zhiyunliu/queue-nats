# queue-nats

基于 [NATS](https://nats.io) 实现的消息队列适配器，为 [glue](https://github.com/zhiyunliu/glue) 框架提供标准的生产者/消费者接口。

## 功能特性

| 特性 | `nats`（基础） | `natsjetstream`（持久化） |
|---|:---:|:---:|
| 发布/订阅 | ✅ | ✅ |
| 竞争消费（队列组） | ✅ | ✅ |
| 消息持久化 | ❌ | ✅ |
| Ack / Nack | 无状态 | ✅ |
| 自动重试 | ❌ | ✅ |
| 死信队列 | ✅ | ✅ |
| 延迟投递 | ✅ | ✅ |
| 批量发送 | ✅ | ✅ |

## 安装

```bash
go get github.com/zhiyunliu/queue-nats@latest
```

## 子包说明

```
queue-nats/
├── nats/           基础 NATS 队列（高吞吐、低延迟、无需持久化）
├── natsjetstream/  JetStream 持久化队列（可靠投递、重试、死信）
└── natsdelay/      共享延迟队列引擎（内存最小堆）
```

根包一次注册所有适配器：

```go
import _ "github.com/zhiyunliu/queue-nats"
```

如只需单个适配器：

```go
import _ "github.com/zhiyunliu/queue-nats/nats"
// 或
import _ "github.com/zhiyunliu/queue-nats/natsjetstream"
```

---

## 配置说明

配置文件使用 JSON 格式（`config.json`），完整示例如下：

```json
{
    "app": {
        "mode": "release",
        "ip_mask": "192.168"
    },
    "nats": {
        "default": {
            "addrs": ["nats://localhost:4222"],
            "username": "",
            "password": "",
            "token": ""
        }
    },
    "natsjetstream": {
        "default": {
            "addrs": ["nats://localhost:4222"],
            "username": "",
            "password": "",
            "token": ""
        }
    },
    "queues": {
        "nats-default": {
            "proto": "nats",
            "addr": "nats://default",
            "delay_interval": 2,
            "deadletter_queue": "",
            "group_name": ""
        },
        "js-default": {
            "proto": "natsjetstream",
            "addr": "natsjetstream://default",
            "delay_interval": 2,
            "deadletter_queue": "",
            "group_name": "",
            "concurrency": 100,
            "ack_wait_seconds": 30,
            "max_deliver": 4
        }
    },
    "servers": {
        "apiserver": {
            "config": {"addr": ":8080", "status": "start"}
        },
        "mqcserver": {
            "config": {"addr": "queues://nats-default", "status": "start"},
            "tasks": [
                {"queue": "order.created", "service": "/order/created"},
                {"queue": "order.paid",    "service": "/order/paid", "disable_retry": true}
            ]
        }
    }
}
```

### 配置项说明

#### `nats` / `natsjetstream` 服务器连接配置

| 字段 | 类型 | 说明 |
|---|---|---|
| `addrs` | `[]string` | NATS 服务器地址列表，支持集群 |
| `username` | `string` | 用户名（可选） |
| `password` | `string` | 密码（可选） |
| `token` | `string` | Token 认证（可选） |

#### `queues` 队列配置

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `proto` | `string` | — | 适配器协议：`nats` 或 `natsjetstream` |
| `addr` | `string` | — | 格式：`<proto>://<服务器配置名>`，如 `nats://default` |
| `delay_interval` | `int` | `2` | 延迟队列轮询间隔（秒） |
| `deadletter_queue` | `string` | `""` | 死信队列主题名，为空则禁用 |
| `group_name` | `string` | `AppName` | 消费者组名，默认使用 `global.AppName` |
| `concurrency` | `int` | `100` | 并发消费数（仅 `natsjetstream`） |
| `ack_wait_seconds` | `int` | `30` | 消息确认超时秒数（仅 `natsjetstream`） |
| `max_deliver` | `int` | `4` | 最大投递次数（仅 `natsjetstream`，含首次） |

#### `servers.mqcserver` 消费服务配置

| 字段 | 说明 |
|---|---|
| `config.addr` | 格式：`queues://<队列配置名>`，指向 `queues` 中的某一项 |
| `config.status` | `start` 启动 / `stop` 停止 |
| `tasks[].queue` | 订阅的 NATS 主题（subject） |
| `tasks[].service` | 路由到消费处理器的服务路径 |
| `tasks[].disable_retry` | 是否禁用重试，默认 `false` |

---

## 使用示例

### 应用入口（main.go）

```go
package main

import (
    "github.com/zhiyunliu/glue"
    _ "github.com/zhiyunliu/queue-nats"   // 注册 nats + natsjetstream 适配器

    "github.com/zhiyunliu/glue/global"
    "github.com/zhiyunliu/glue/log"
)

func main() {
    global.AppName = "myapp"
    app := glue.NewApp(glue.LogParams(log.WithConcurrency(1)))
    app.Start()
}
```

### 注册服务（app.go）

```go
package main

import (
    "github.com/zhiyunliu/glue"
    "github.com/zhiyunliu/glue/context"
    "github.com/zhiyunliu/glue/global"
    "github.com/zhiyunliu/glue/log"
    "github.com/zhiyunliu/glue/queue"
    "github.com/zhiyunliu/glue/server/api"
    "github.com/zhiyunliu/glue/server/mqc"
    "github.com/zhiyunliu/glue/transport"
    "github.com/zhiyunliu/golibs/xtypes"
)

func init() {
    global.AppName = "myapp"
    glue.Server(
        apiserver(),
        mqcserver(),
    )
}

// apiserver 注册 HTTP API，内部发送消息到 NATS
func apiserver() transport.Server {
    srv := api.New("apiserver",
        api.WithServiceName("apiserver"),
        api.Log(log.WithRequest(), log.WithResponse()),
    )

    srv.Handle("/order/submit", func(ctx context.Context) interface{} {
        // 构建消息，自动携带 RequestID
        msg, err := queue.NewMsg(
            xtypes.XMap{"order_id": "1001", "amount": 99.9},
            queue.WithXRequestID(ctx.Log().SessionID()),
        )
        if err != nil {
            return err
        }

        // 通过 glue.Queue 高层接口发送，队列名对应 config.json 中的 queues 配置项
        if err := glue.Queue("nats-default").Send(ctx.Context(), "order.created", msg); err != nil {
            ctx.Log().Errorf("send queue: %v", err)
            return err
        }
        return xtypes.XMap{"status": "ok"}
    })

    return srv
}

// mqcserver 注册消费处理器，订阅 NATS 主题
func mqcserver() transport.Server {
    srv := mqc.New("mqcserver",
        mqc.Log(log.WithRequest(), log.WithResponse()),
    )

    // 路由路径对应 config.json tasks[].service
    srv.Handle("/order/created", func(ctx context.Context) interface{} {
        var body xtypes.XMap
        if err := ctx.Request().Body().ScanTo(&body); err != nil {
            return err
        }
        ctx.Log().Infof("收到订单创建消息: order_id=%s", body.GetString("order_id"))
        // 返回 nil 或任意值均视为处理成功（Ack）
        return nil
    })

    srv.Handle("/order/paid", func(ctx context.Context) interface{} {
        ctx.Log().Info("收到支付完成消息")
        return xtypes.XMap{"handled": true}
    })

    return srv
}
```

### 延迟投递

```go
// 30 秒后将消息投递到 "order.timeout" 主题
msg, _ := queue.NewMsg(xtypes.XMap{"order_id": "1001"})
err := glue.Queue("nats-default").DelaySend(ctx.Context(), "order.timeout", msg, 30)
```

### 批量发送

```go
msgs := make([]interface{}, 3)
for i := range msgs {
    msgs[i] = xtypes.XMap{"index": i}
}
err := glue.Queue("nats-default").BatchSend(ctx.Context(), "batch.topic", msgs...)
```

---

## 延迟队列原理

延迟投递由 `natsdelay` 包实现，基于**内存最小堆**：

1. 调用 `DelaySend` 时，消息按到期时间戳存入堆
2. 后台 goroutine 每 `delay_interval` 秒轮询一次，弹出所有已到期的消息
3. 到期消息通过生产者正常发布到目标主题

> **注意**：延迟队列为内存态，进程重启后未到期的延迟消息将丢失。
> 如需持久化延迟，推荐使用 JetStream 配合外部调度机制。

---

## 与其他队列适配器对比

| | `queue-nats` | `queue-redis` |
|---|---|---|
| 协议名称 | `nats` / `natsjetstream` | `redis` / `streamredis` |
| 服务器地址配置节 | `nats` / `natsjetstream` | `redis` |
| 持久化方案 | JetStream（内置） | Redis Streams |
| 延迟队列 | 内存最小堆 | Redis ZSet + Lua |

---

## 运行测试

```bash
# 启动本地 NATS 服务器（需安装 nats-server）
nats-server -js   # -js 启用 JetStream

# 运行所有测试（无服务器时集成测试自动 skip）
go test ./...

# 仅运行延迟队列单元测试（无需服务器）
go test ./natsdelay/... -v

# 运行集成测试（需要运行中的 NATS 服务器）
go test ./nats/... -v -timeout 30s
go test ./natsjetstream/... -v -timeout 60s
```

---

## 依赖关系

| 包 | 版本 | 用途 |
|---|---|---|
| `github.com/nats-io/nats.go` | v1.49.0 | NATS Go 客户端 |
| `github.com/zhiyunliu/glue` | v0.8.13 | 框架核心接口 |
| `github.com/zhiyunliu/golibs` | v0.4.0 | 工具库 |
| `github.com/orcaman/concurrent-map/v2` | v2.0.1 | 并发安全 Map |

## 许可证

本项目基于 [Apache License 2.0](./LICENSE) 开源。

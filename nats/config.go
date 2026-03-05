package nats

import (
	"strings"

	gnat "github.com/nats-io/nats.go"
	"github.com/zhiyunliu/glue/config"
	"github.com/zhiyunliu/glue/queue"
	"github.com/zhiyunliu/golibs/xnet"
)

// ServerConfig holds NATS server connection settings resolved from the glue config tree.
type ServerConfig struct {
	Addrs    []string `json:"addrs" yaml:"addrs"`
	Username string   `json:"username" yaml:"username"`
	Password string   `json:"password" yaml:"password"`
	Token    string   `json:"token" yaml:"token"`
}

// ProducerOptions holds producer-level settings.
type ProducerOptions struct {
	DelayInterval int `json:"delay_interval" yaml:"delay_interval"`
}

// ConsumerConfig holds consumer-level settings.
type ConsumerConfig struct {
	GroupName       string `json:"group_name" yaml:"group_name"`
	DeadLetterQueue string `json:"deadletter_queue" yaml:"deadletter_queue"`
}

// getNatsConn parses the "addr" field (format: nats://configName), resolves the
// NATS server settings from the glue config tree, and returns an active connection.
func getNatsConn(cfg config.Config, opts ...queue.Option) (conn *gnat.Conn, err error) {
	addr := cfg.Value("addr").String()
	protoType, configName, err := xnet.Parse(addr)
	if err != nil {
		return nil, err
	}
	rootCfg := cfg.Root()
	natsCfg := rootCfg.Get(protoType).Get(configName)

	serverCfg := &ServerConfig{}
	_ = natsCfg.ScanTo(serverCfg)

	var natsOpts []gnat.Option
	if serverCfg.Username != "" {
		natsOpts = append(natsOpts, gnat.UserInfo(serverCfg.Username, serverCfg.Password))
	}
	if serverCfg.Token != "" {
		natsOpts = append(natsOpts, gnat.Token(serverCfg.Token))
	}

	serverURL := gnat.DefaultURL
	if len(serverCfg.Addrs) > 0 {
		serverURL = strings.Join(serverCfg.Addrs, ",")
	}

	conn, err = gnat.Connect(serverURL, natsOpts...)
	return
}

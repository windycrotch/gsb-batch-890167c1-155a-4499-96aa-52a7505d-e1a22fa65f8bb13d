package config

import (
	"time"

	"github.com/caarlos0/env/v9"
)

type Config struct {
	DatabaseURL        string        `env:"DATABASE_URL,notEmpty"`
	APIPort            string        `env:"API_PORT" envDefault:"8080"`
	RedisAddr          string        `env:"REDIS_ADDR" envDefault:"localhost:6379"`
	MaxConcurrentTasks int           `env:"MAX_CONCURRENT_TASKS" envDefault:"10"`
	ReadHeaderTimeout  time.Duration `env:"READ_HEADER_TIMEOUT" envDefault:"2s"`
	OriginTTL          int           `env:"ORIGIN_TTL" envDefault:"10"`
	PlayoutPath        string        `env:"PLAYOUT_PATH" envDefault:"/tmp"`
	PlayoutPort        string        `env:"PLAYOUT_PORT" envDefault:"8081"`
	SourceRTMPAddr     string        `env:"SOURCE_RTMP_ADDR" envDefault:"rtmp://media-server:1935"`
	OriginBaseURL      string        `env:"ORIGIN_BASE_URL" envDefault:"http://localhost:8081/playout"`
	RunLockTTL         time.Duration `env:"RUN_LOCK_TTL" envDefault:"30s"`
	OriginRecordTTL    time.Duration `env:"ORIGIN_RECORD_TTL" envDefault:"30s"`
	HeartbeatInterval  time.Duration `env:"HEARTBEAT_INTERVAL" envDefault:"5s"`
}

func New() (*Config, error) {
	var cfg Config
	if err := env.Parse(&cfg); err != nil {
		return nil, err
	}

	return &cfg, nil
}

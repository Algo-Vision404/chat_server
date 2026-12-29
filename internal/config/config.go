// Package config loads server configuration from environment variables.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Addr        string
	DatabaseURL string
	LogLevel    string
	// AutoMigrate applies pending migrations on startup.
	AutoMigrate bool

	AccessTTL  time.Duration
	RefreshTTL time.Duration
	// Argon2id parameters. Defaults follow the OWASP minimum (19 MiB, t=2, p=1).
	ArgonMemoryKiB uint32
	ArgonTime      uint32
	ArgonThreads   uint8

	// Heartbeat and watermark contract.
	WatermarkInterval time.Duration // periodic watermarks frame, sent even when empty
	SnapshotInterval  time.Duration // full membership snapshot cadence
	PingInterval      time.Duration // protocol-level ping (liveness only)
	SessionCheck      time.Duration // how often a live connection re-validates its token

	AllowedOrigins []string

	// Presence and typing.
	AwayAfter      time.Duration
	PresenceGrace  time.Duration
	TypingTTL      time.Duration
	TypingThrottle time.Duration

	// Limits and backpressure.
	MaxFrameBytes    int64
	MaxBodyChars     int
	OutboundQueue    int
	WriteTimeout     time.Duration
	RateUserPerSec   float64
	RateUserBurst    int
	RateIPPerSec     float64
	RateIPBurst      int
	RateAuthPerSec   float64
	RateAuthBurst    int
	RateSyncPerSec   float64
	RateSyncBurst    int
	RateTypingPerSec float64
	RateTypingBurst  int

	// Broker selects live fan-out: "inprocess" (single node) or "redis".
	Broker   string
	RedisURL string

	ShutdownTimeout time.Duration
	OTelStdout      bool
	MetricsEnabled  bool
}

func Default() Config {
	return Config{
		Addr:              ":8080",
		DatabaseURL:       "postgres://chat:chat@localhost:55432/chat?sslmode=disable",
		LogLevel:          "info",
		AutoMigrate:       true,
		AccessTTL:         15 * time.Minute,
		RefreshTTL:        30 * 24 * time.Hour,
		ArgonMemoryKiB:    19 * 1024,
		ArgonTime:         2,
		ArgonThreads:      1,
		WatermarkInterval: 15 * time.Second,
		SnapshotInterval:  60 * time.Second,
		PingInterval:      20 * time.Second,
		SessionCheck:      15 * time.Second,
		AwayAfter:         5 * time.Minute,
		PresenceGrace:     10 * time.Second,
		TypingTTL:         5 * time.Second,
		TypingThrottle:    2 * time.Second,
		MaxFrameBytes:     64 * 1024,
		MaxBodyChars:      4000,
		OutboundQueue:     256,
		WriteTimeout:      10 * time.Second,
		RateUserPerSec:    20,
		RateUserBurst:     40,
		RateIPPerSec:      50,
		RateIPBurst:       100,
		RateAuthPerSec:    1,
		RateAuthBurst:     10,
		RateSyncPerSec:    100,
		RateSyncBurst:     300,
		RateTypingPerSec:  10,
		RateTypingBurst:   20,
		Broker:            "inprocess",
		RedisURL:          "redis://localhost:56379/0",
		ShutdownTimeout:   15 * time.Second,
		MetricsEnabled:    true,
	}
}

// FromEnv overlays CHAT_* environment variables on the defaults.
func FromEnv() (Config, error) {
	c := Default()
	var errs []string
	str := func(key string, dst *string) {
		if v, ok := os.LookupEnv(key); ok {
			*dst = v
		}
	}
	dur := func(key string, dst *time.Duration) {
		if v, ok := os.LookupEnv(key); ok {
			d, err := time.ParseDuration(v)
			if err != nil || d <= 0 {
				errs = append(errs, fmt.Sprintf("%s: invalid duration %q", key, v))
				return
			}
			*dst = d
		}
	}
	boolean := func(key string, dst *bool) {
		if v, ok := os.LookupEnv(key); ok {
			b, err := strconv.ParseBool(v)
			if err != nil {
				errs = append(errs, fmt.Sprintf("%s: invalid bool %q", key, v))
				return
			}
			*dst = b
		}
	}
	integer := func(key string, dst *int) {
		if v, ok := os.LookupEnv(key); ok {
			n, err := strconv.Atoi(v)
			if err != nil || n <= 0 {
				errs = append(errs, fmt.Sprintf("%s: invalid positive int %q", key, v))
				return
			}
			*dst = n
		}
	}
	float := func(key string, dst *float64) {
		if v, ok := os.LookupEnv(key); ok {
			f, err := strconv.ParseFloat(v, 64)
			if err != nil || f <= 0 {
				errs = append(errs, fmt.Sprintf("%s: invalid positive number %q", key, v))
				return
			}
			*dst = f
		}
	}

	str("CHAT_ADDR", &c.Addr)
	str("CHAT_DATABASE_URL", &c.DatabaseURL)
	str("CHAT_LOG_LEVEL", &c.LogLevel)
	str("CHAT_BROKER", &c.Broker)
	str("CHAT_REDIS_URL", &c.RedisURL)
	boolean("CHAT_AUTO_MIGRATE", &c.AutoMigrate)
	dur("CHAT_ACCESS_TTL", &c.AccessTTL)
	dur("CHAT_REFRESH_TTL", &c.RefreshTTL)
	dur("CHAT_WATERMARK_INTERVAL", &c.WatermarkInterval)
	dur("CHAT_SNAPSHOT_INTERVAL", &c.SnapshotInterval)
	dur("CHAT_PING_INTERVAL", &c.PingInterval)
	dur("CHAT_SESSION_CHECK", &c.SessionCheck)
	dur("CHAT_AWAY_AFTER", &c.AwayAfter)
	dur("CHAT_PRESENCE_GRACE", &c.PresenceGrace)
	dur("CHAT_TYPING_TTL", &c.TypingTTL)
	dur("CHAT_TYPING_THROTTLE", &c.TypingThrottle)
	dur("CHAT_WRITE_TIMEOUT", &c.WriteTimeout)
	dur("CHAT_SHUTDOWN_TIMEOUT", &c.ShutdownTimeout)
	integer("CHAT_MAX_BODY_CHARS", &c.MaxBodyChars)
	integer("CHAT_OUTBOUND_QUEUE", &c.OutboundQueue)
	integer("CHAT_RATE_USER_BURST", &c.RateUserBurst)
	integer("CHAT_RATE_IP_BURST", &c.RateIPBurst)
	integer("CHAT_RATE_AUTH_BURST", &c.RateAuthBurst)
	integer("CHAT_RATE_SYNC_BURST", &c.RateSyncBurst)
	integer("CHAT_RATE_TYPING_BURST", &c.RateTypingBurst)
	float("CHAT_RATE_SYNC_PER_SEC", &c.RateSyncPerSec)
	float("CHAT_RATE_TYPING_PER_SEC", &c.RateTypingPerSec)
	float("CHAT_RATE_USER_PER_SEC", &c.RateUserPerSec)
	float("CHAT_RATE_IP_PER_SEC", &c.RateIPPerSec)
	float("CHAT_RATE_AUTH_PER_SEC", &c.RateAuthPerSec)
	boolean("CHAT_OTEL_STDOUT", &c.OTelStdout)
	boolean("CHAT_METRICS", &c.MetricsEnabled)
	if v, ok := os.LookupEnv("CHAT_MAX_FRAME_BYTES"); ok {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n < 1024 {
			errs = append(errs, "CHAT_MAX_FRAME_BYTES: must be an integer >= 1024")
		} else {
			c.MaxFrameBytes = n
		}
	}
	if v, ok := os.LookupEnv("CHAT_ALLOWED_ORIGINS"); ok && v != "" {
		for _, o := range strings.Split(v, ",") {
			if o = strings.TrimSpace(o); o != "" {
				c.AllowedOrigins = append(c.AllowedOrigins, o)
			}
		}
	}
	if len(errs) > 0 {
		return c, fmt.Errorf("config: %s", strings.Join(errs, "; "))
	}
	return c, c.Validate()
}

func (c Config) Validate() error {
	if c.SnapshotInterval < c.WatermarkInterval {
		return fmt.Errorf("config: snapshot interval (%s) must be >= watermark interval (%s)", c.SnapshotInterval, c.WatermarkInterval)
	}
	if c.DatabaseURL == "" {
		return fmt.Errorf("config: CHAT_DATABASE_URL is required")
	}
	if c.Broker != "inprocess" && c.Broker != "redis" {
		return fmt.Errorf("config: CHAT_BROKER must be 'inprocess' or 'redis', got %q", c.Broker)
	}
	return nil
}

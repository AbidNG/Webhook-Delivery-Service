package config

import (
	"os"
	"strconv"
	"time"
)

// Config holds runtime configuration for API and Worker services.
type Config struct {
	HTTPAddr       string
	DatabaseURL    string
	RedisAddr      string
	RedisPassword  string
	RedisDB        int
	AdminAPIKey    string
	LogLevel       string

	// Worker settings
	WorkerID            string
	WorkerConcurrency   int
	StreamName          string
	ConsumerGroup       string
	RetryZSetName       string
	LockTTL             time.Duration
	LeaseDuration       time.Duration
	ClaimIdleDuration   time.Duration
	SweeperInterval     time.Duration
	RetryPollInterval   time.Duration
	BaseRetryDelay      time.Duration
	MaxRetryDelay       time.Duration
	DefaultMaxRetries   int
	DefaultTimeout      time.Duration
	ShutdownGracePeriod time.Duration
}

// Load reads configuration from environment variables with safe defaults.
func Load() Config {
	hostname, _ := os.Hostname()
	if hostname == "" {
		hostname = "worker-local"
	}

	return Config{
		HTTPAddr:            getEnv("HTTP_ADDR", ":8080"),
		DatabaseURL:         getEnv("DATABASE_URL", "postgres://webhook:webhook@localhost:5432/webhook_service?sslmode=disable"),
		RedisAddr:           getEnv("REDIS_ADDR", "localhost:6379"),
		RedisPassword:       getEnv("REDIS_PASSWORD", ""),
		RedisDB:             getEnvInt("REDIS_DB", 0),
		AdminAPIKey:         getEnv("ADMIN_API_KEY", "wh_admin_dev_key"),
		LogLevel:            getEnv("LOG_LEVEL", "info"),
		WorkerID:            getEnv("WORKER_ID", hostname),
		WorkerConcurrency:   getEnvInt("WORKER_CONCURRENCY", 16),
		StreamName:          getEnv("REDIS_STREAM_NAME", "webhook:dispatch"),
		ConsumerGroup:       getEnv("REDIS_CONSUMER_GROUP", "webhook-workers"),
		RetryZSetName:       getEnv("REDIS_RETRY_ZSET", "webhook:retry_zset"),
		LockTTL:             getEnvDuration("ENDPOINT_LOCK_TTL", 15*time.Second),
		LeaseDuration:       getEnvDuration("DELIVERY_LEASE_DURATION", 12*time.Second),
		ClaimIdleDuration:   getEnvDuration("CLAIM_IDLE_DURATION", 8*time.Second),
		SweeperInterval:     getEnvDuration("SWEEPER_INTERVAL", 2*time.Second),
		RetryPollInterval:   getEnvDuration("RETRY_POLL_INTERVAL", 250*time.Millisecond),
		BaseRetryDelay:      getEnvDuration("BASE_RETRY_DELAY", 1*time.Second),
		MaxRetryDelay:       getEnvDuration("MAX_RETRY_DELAY", 60*time.Second),
		DefaultMaxRetries:   getEnvInt("DEFAULT_MAX_RETRIES", 5),
		DefaultTimeout:      getEnvDuration("DEFAULT_DELIVERY_TIMEOUT", 5*time.Second),
		ShutdownGracePeriod: getEnvDuration("SHUTDOWN_GRACE_PERIOD", 15*time.Second),
	}
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}

func getEnvDuration(key string, fallback time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return fallback
}

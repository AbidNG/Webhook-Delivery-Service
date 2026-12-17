package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/apple/webhook-delivery-service/internal/config"
	"github.com/apple/webhook-delivery-service/internal/metrics"
	redisqueue "github.com/apple/webhook-delivery-service/internal/queue/redis"
	"github.com/apple/webhook-delivery-service/internal/storage/postgres"
	"github.com/apple/webhook-delivery-service/internal/worker"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func main() {
	cfg := config.Load()
	logger := newLogger(cfg.LogLevel)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	store, err := connectPostgresWithRetry(ctx, cfg.DatabaseURL, logger)
	if err != nil {
		logger.Error("failed to connect to postgres", "error", err)
		os.Exit(1)
	}
	defer store.Close()

	if err := store.RunMigrations(ctx); err != nil {
		logger.Error("failed to ensure migrations", "error", err)
		os.Exit(1)
	}

	queue, err := connectRedisWithRetry(ctx, cfg, logger)
	if err != nil {
		logger.Error("failed to connect to redis", "error", err)
		os.Exit(1)
	}
	defer func() { _ = queue.Close() }()

	m := metrics.New(prometheus.DefaultRegisterer)

	metricsAddr := os.Getenv("METRICS_ADDR")
	if metricsAddr == "" {
		metricsAddr = ":9091"
	}
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	metricsSrv := &http.Server{
		Addr:              metricsAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		logger.Info("worker metrics server listening", "addr", metricsAddr)
		if err := metricsSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("metrics server error", "error", err)
		}
	}()

	engine := worker.NewEngine(cfg, store, queue, m, logger)
	if err := engine.Run(ctx); err != nil {
		logger.Error("worker engine exited with error", "error", err)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = metricsSrv.Shutdown(shutdownCtx)
}

func newLogger(level string) *slog.Logger {
	var lvl slog.Level
	switch level {
	case "debug":
		lvl = slog.LevelDebug
	case "warn":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: lvl}))
}

func connectPostgresWithRetry(ctx context.Context, dsn string, logger *slog.Logger) (*postgres.Store, error) {
	var lastErr error
	for i := 0; i < 20; i++ {
		store, err := postgres.New(ctx, dsn)
		if err == nil {
			return store, nil
		}
		lastErr = err
		logger.Warn("worker waiting for postgres...", "attempt", i+1, "error", err)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(1500 * time.Millisecond):
		}
	}
	return nil, lastErr
}

func connectRedisWithRetry(ctx context.Context, cfg config.Config, logger *slog.Logger) (*redisqueue.Queue, error) {
	var lastErr error
	for i := 0; i < 20; i++ {
		q, err := redisqueue.New(ctx, cfg.RedisAddr, cfg.RedisPassword, cfg.RedisDB, cfg.StreamName, cfg.ConsumerGroup, cfg.RetryZSetName)
		if err == nil {
			return q, nil
		}
		lastErr = err
		logger.Warn("worker waiting for redis...", "attempt", i+1, "error", err)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(1500 * time.Millisecond):
		}
	}
	return nil, lastErr
}

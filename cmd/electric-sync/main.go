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

	"github.com/electric-sql/electric-sync-go/internal/config"
	"github.com/electric-sql/electric-sync-go/internal/httpapi"
	"github.com/electric-sql/electric-sync-go/internal/postgres"
	"github.com/electric-sql/electric-sync-go/internal/replication"
	"github.com/electric-sql/electric-sync-go/internal/shape"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		if err := healthcheck(); err != nil {
			logger.Error("healthcheck failed", "error", err)
			os.Exit(1)
		}
		return
	}
	if err := run(logger); err != nil {
		logger.Error("service stopped", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	source, err := postgres.Open(ctx, cfg.PooledDatabaseURL)
	if err != nil {
		return err
	}
	defer source.Close()
	manager := shape.NewManager(source, cfg.MaxLogEntries)
	replicator := replication.New(cfg.DatabaseURL, cfg.Publication, cfg.Slot, source.Pool, manager, logger)
	replicationErrors := make(chan error, 1)
	go func() { replicationErrors <- replicator.Run(ctx) }()
	handler := httpapi.New(manager, replicator, httpapi.Config{
		Secret: cfg.Secret, AllowDelete: cfg.AllowDelete, LongPollTimeout: cfg.LongPollTimeout,
		SSETimeout: 60 * time.Second, Keepalive: 21 * time.Second,
		CacheMaxAge: cfg.CacheMaxAge, CacheStaleAge: cfg.CacheStaleAge, Version: cfg.Version,
	}, logger)
	server := &http.Server{
		Addr: cfg.HTTPAddr, Handler: handler,
		ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 75 * time.Second,
	}
	serverErrors := make(chan error, 1)
	go func() {
		logger.Info("HTTP server listening", "address", cfg.HTTPAddr)
		serverErrors <- server.ListenAndServe()
	}()
	select {
	case err := <-replicationErrors:
		if !errors.Is(err, context.Canceled) {
			return err
		}
	case err := <-serverErrors:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	return server.Shutdown(shutdownCtx)
}

func healthcheck() error {
	port := os.Getenv("ELECTRIC_PORT")
	if port == "" {
		port = "3000"
	}
	client := http.Client{Timeout: 5 * time.Second}
	response, err := client.Get("http://localhost:" + port + "/v1/health")
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return errors.New(response.Status)
	}
	return nil
}

package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/varxnnn/go_streaming_ai_gateway/internal/config"
	"github.com/varxnnn/go_streaming_ai_gateway/internal/gateway"
)

func newMux(gw http.Handler, metrics *gateway.Metrics, ready *atomic.Bool) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if reqID := r.Header.Get("X-Request-ID"); reqID != "" {
			w.Header().Set("X-Request-ID", reqID)
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if reqID := r.Header.Get("X-Request-ID"); reqID != "" {
			w.Header().Set("X-Request-ID", reqID)
		}
		if !ready.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("shutting down"))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ready"))
	})
	mux.HandleFunc("/metrics", metrics.Handler())
	mux.Handle("/", gw)
	return mux
}

func main() {
	configPath := flag.String("config", "config/routes.example.json", "path to JSON route config")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg, err := config.Load(*configPath)
	if err != nil {
		logger.Error("failed to load configuration", "error", err)
		os.Exit(1)
	}

	if missing := cfg.MissingAuthEnvVars(); len(missing) > 0 {
		logger.Warn("upstream auth environment variables are unset; outbound requests will omit credentials for those upstreams",
			"missing_env_vars", missing,
		)
	}

	metrics := gateway.NewMetrics()
	router := gateway.NewRouter(cfg.Routes, cfg.BreakerFailureThreshold, cfg.BreakerResetTimeout())
	gw := gateway.NewGateway(cfg, router, metrics, logger)

	var ready atomic.Bool
	ready.Store(true)

	// Intentionally omit WriteTimeout so long lived SSE token streams are never terminated mid flight.
	srv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           newMux(gw, metrics, &ready),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		logger.Info("starting streaming gateway", "addr", cfg.ListenAddr, "routes", len(cfg.Routes))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("server exited unexpectedly", "error", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	ready.Store(false)
	logger.Info("shutting down gracefully; /readyz marked unavailable")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("forced shutdown error", "error", err)
		os.Exit(1)
	}
}

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

func main() {
	primaryAddr := flag.String("primary-addr", "127.0.0.1:18081", "listen address for flaky/rate-limited primary mock upstream")
	fallbackAddr := flag.String("fallback-addr", "127.0.0.1:18082", "listen address for healthy fallback mock upstream")
	tokenDelay := flag.Duration("token-delay", 120*time.Millisecond, "delay between streamed SSE chunks")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	var primaryCounter atomic.Uint64

	primaryMux := http.NewServeMux()
	primaryMux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		n := primaryCounter.Add(1)
		// Fail odd requests with 429 so the very first curl demonstrates automatic pre-header failover.
		if n%2 == 1 {
			logger.Info("mock primary returning 429", "attempt_count", n, "path", r.URL.Path)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, `{"error":"rate_limited","provider":"mock_primary"}`)
			return
		}
		logger.Info("mock primary streaming SSE", "attempt_count", n, "path", r.URL.Path)
		streamResponse(w, r, "mock_primary", *tokenDelay)
	})

	fallbackMux := http.NewServeMux()
	fallbackMux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		logger.Info("mock fallback streaming SSE", "path", r.URL.Path)
		streamResponse(w, r, "mock_fallback", *tokenDelay)
	})

	primarySrv := &http.Server{
		Addr:              *primaryAddr,
		Handler:           primaryMux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	fallbackSrv := &http.Server{
		Addr:              *fallbackAddr,
		Handler:           fallbackMux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var wg sync.WaitGroup
	for _, item := range []struct {
		name string
		srv  *http.Server
	}{
		{name: "primary", srv: primarySrv},
		{name: "fallback", srv: fallbackSrv},
	} {
		wg.Add(1)
		go func(name string, s *http.Server) {
			defer wg.Done()
			logger.Info("mock upstream listening", "role", name, "addr", s.Addr)
			if err := s.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				logger.Error("mock upstream failed", "role", name, "error", err)
			}
		}(item.name, item.srv)
	}

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = primarySrv.Shutdown(shutdownCtx)
	_ = fallbackSrv.Shutdown(shutdownCtx)
	wg.Wait()
}

func streamResponse(w http.ResponseWriter, r *http.Request, provider string, delay time.Duration) {
	if strings.HasPrefix(r.URL.Path, "/v1/data") {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w, `{"provider":%q,"status":"ok","items":["alpha","beta"]}`+"\n", provider)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)

	flusher, _ := w.(http.Flusher)
	tokens := []string{"Streaming", " from", " " + provider, " with", " zero-copy", " SSE", " flush."}
	for idx, tok := range tokens {
		select {
		case <-r.Context().Done():
			return
		default:
		}
		_, _ = fmt.Fprintf(w, "data: {\"index\":%d,\"provider\":%q,\"token\":%q}\n\n", idx, provider, tok)
		if flusher != nil {
			flusher.Flush()
		}
		select {
		case <-r.Context().Done():
			return
		case <-time.After(delay):
		}
	}
	_, _ = io.WriteString(w, "data: [DONE]\n\n")
	if flusher != nil {
		flusher.Flush()
	}
}

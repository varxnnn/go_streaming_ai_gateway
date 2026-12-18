package gateway

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/varxnnn/go_streaming_ai_gateway/internal/config"
)

var (
	errRetryableUpstream = errors.New("retryable upstream status")
	errClientCanceled    = errors.New("client request canceled")
)

// Gateway routes HTTP/SSE requests across cost-ranked upstreams with pre-header failover.
type Gateway struct {
	cfg       *config.Config
	router    *Router
	metrics   *Metrics
	logger    *slog.Logger
	transport *http.Transport
}

// NewGateway constructs a streaming reverse proxy gateway.
func NewGateway(cfg *config.Config, router *Router, metrics *Metrics, logger *slog.Logger) *Gateway {
	if metrics != nil && router != nil {
		metrics.SetBreakerReader(router.BreakerStates)
	}
	tr := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   5 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:          256,
		MaxIdleConnsPerHost:   64,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: cfg.ResponseHeaderTimeout(),
	}
	return &Gateway{
		cfg:       cfg,
		router:    router,
		metrics:   metrics,
		logger:    logger,
		transport: tr,
	}
}

// ServeHTTP handles route lookup, body buffering, pre-header failover, and SSE streaming.
func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	g.metrics.RequestsTotal.Add(1)
	reqID := r.Header.Get("X-Request-ID")
	if reqID == "" {
		reqID = newRequestID()
	}

	route, ok := g.router.Match(r.URL.Path)
	if !ok {
		writeJSONError(w, http.StatusNotFound, "no matching route", reqID)
		return
	}

	var bodyBytes []byte
	if r.Body != nil && r.Body != http.NoBody {
		limited := http.MaxBytesReader(w, r.Body, g.cfg.MaxBodyBytes)
		var err error
		bodyBytes, err = io.ReadAll(limited)
		_ = limited.Close()
		if err != nil {
			var maxErr *http.MaxBytesError
			if errors.As(err, &maxErr) {
				writeJSONError(w, http.StatusRequestEntityTooLarge, "request body too large", reqID)
				return
			}
			writeJSONError(w, http.StatusBadRequest, "failed to read request body", reqID)
			return
		}
	}

	candidates := g.router.SelectCandidates(route)
	if len(candidates) == 0 {
		writeJSONError(w, http.StatusServiceUnavailable, "all upstream circuits are open", reqID)
		return
	}

	forwardPath := computeForwardPath(r.URL.Path, route)
	attempted := 0

	for idx, upstream := range candidates {
		if r.Context().Err() != nil {
			return
		}

		breaker := g.router.Breaker(upstream.Name)
		allowed, isProbe := breaker.Acquire()
		if !allowed {
			continue
		}
		attempted++

		shouldRetry := g.tryUpstream(w, r, route, upstream, forwardPath, bodyBytes, reqID, attempted, breaker, isProbe)
		if !shouldRetry {
			return
		}

		if r.Context().Err() != nil {
			return
		}

		if idx < len(candidates)-1 {
			g.metrics.FailoversTotal.Add(1)
			g.logger.Warn("upstream attempt failed, failing over",
				"request_id", reqID,
				"route", route.Name,
				"failed_upstream", upstream.Name,
				"next_upstream", candidates[idx+1].Name,
			)
		}
	}

	if r.Context().Err() != nil {
		return
	}
	if attempted == 0 {
		writeJSONError(w, http.StatusServiceUnavailable, "all upstream circuits are open", reqID)
		return
	}
	writeJSONError(w, http.StatusBadGateway, "all upstream providers failed", reqID)
}

func (g *Gateway) tryUpstream(
	w http.ResponseWriter,
	r *http.Request,
	route config.Route,
	upstream config.Upstream,
	forwardPath string,
	bodyBytes []byte,
	reqID string,
	attemptNum int,
	breaker *CircuitBreaker,
	isProbe bool,
) bool {
	attemptReq := cloneAttemptRequest(r, bodyBytes)
	attemptStart := time.Now()
	headersSent := false
	outcomeRecorded := false
	shouldRetry := false

	proxy := &httputil.ReverseProxy{
		Transport:     g.transport,
		FlushInterval: -1,
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(upstream.ParsedURL)
			pr.Out.URL.Path = singleJoiningSlash(upstream.ParsedURL.Path, forwardPath)
			pr.Out.URL.RawPath = ""
			pr.SetXForwarded()
			pr.Out.Header.Set("X-Request-ID", reqID)
			stripSensitiveHeaders(pr.Out.Header, upstream.AuthHeader)
			injectAuth(pr.Out.Header, upstream)
		},
		ModifyResponse: func(resp *http.Response) error {
			g.metrics.RecordUpstreamDuration(upstream.Name, time.Since(attemptStart))

			if resp.Request != nil && resp.Request.Context().Err() != nil {
				if isProbe && !outcomeRecorded {
					breaker.CancelProbe()
				}
				outcomeRecorded = true
				_ = resp.Body.Close()
				return errClientCanceled
			}

			g.metrics.RecordUpstreamStatus(upstream.Name, resp.StatusCode)
			if isRetryableStatus(resp.StatusCode) {
				outcomeRecorded = true
				if breaker.RecordFailure() {
					g.metrics.BreakerTripsTotal.Add(1)
				}
				_ = resp.Body.Close()
				shouldRetry = true
				return fmt.Errorf("%w: %d", errRetryableUpstream, resp.StatusCode)
			}

			outcomeRecorded = true
			breaker.RecordSuccess()
			headersSent = true
			resp.Header.Set("X-Gateway-Upstream", upstream.Name)
			resp.Header.Set("X-Upstream-Provider", upstream.Name)
			resp.Header.Set("X-Failover-Attempt", strconv.Itoa(attemptNum))
			resp.Header.Set("X-Accel-Buffering", "no")
			resp.Header.Set("X-Request-ID", reqID)
			return nil
		},
		ErrorHandler: func(_ http.ResponseWriter, req *http.Request, err error) {
			if errors.Is(err, errRetryableUpstream) {
				if !headersSent {
					shouldRetry = true
				}
				return
			}
			if errors.Is(err, errClientCanceled) || req.Context().Err() != nil {
				if isProbe && !outcomeRecorded {
					breaker.CancelProbe()
				}
				shouldRetry = false
				return
			}
			if headersSent {
				shouldRetry = false
				g.logger.Warn("mid-stream upstream abort after headers sent",
					"request_id", reqID,
					"route", route.Name,
					"upstream", upstream.Name,
					"error", g.redactSecrets(err.Error()),
				)
				return
			}

			g.metrics.RecordUpstreamDuration(upstream.Name, time.Since(attemptStart))
			g.metrics.RecordUpstreamStatus(upstream.Name, 0)
			outcomeRecorded = true
			if breaker.RecordFailure() {
				g.metrics.BreakerTripsTotal.Add(1)
			}
			g.logger.Warn("upstream transport error",
				"request_id", reqID,
				"route", route.Name,
				"upstream", upstream.Name,
				"error", g.redactSecrets(err.Error()),
			)
			shouldRetry = true
		},
	}

	proxy.ServeHTTP(w, attemptReq)
	if headersSent {
		return false
	}
	return shouldRetry
}

func computeForwardPath(reqPath string, route config.Route) string {
	if !route.StripPrefix {
		return reqPath
	}
	trimmed := strings.TrimPrefix(reqPath, route.PathPrefix)
	if !strings.HasPrefix(trimmed, "/") {
		trimmed = "/" + trimmed
	}
	return trimmed
}

func cloneAttemptRequest(r *http.Request, bodyBytes []byte) *http.Request {
	attemptReq := r.Clone(r.Context())
	if len(bodyBytes) > 0 {
		attemptReq.Body = io.NopCloser(bytes.NewReader(bodyBytes))
		attemptReq.ContentLength = int64(len(bodyBytes))
		attemptReq.GetBody = func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(bodyBytes)), nil
		}
		return attemptReq
	}
	attemptReq.Body = http.NoBody
	attemptReq.ContentLength = 0
	return attemptReq
}

func stripSensitiveHeaders(h http.Header, customAuthHeader string) {
	h.Del("Authorization")
	h.Del("Proxy-Authorization")
	h.Del("X-API-Key")
	if customAuthHeader != "" {
		h.Del(customAuthHeader)
	}
}

func injectAuth(h http.Header, u config.Upstream) {
	if u.AuthEnv == "" {
		return
	}
	secret := os.Getenv(u.AuthEnv)
	if secret == "" {
		return
	}
	header := u.AuthHeader
	if header == "" || strings.EqualFold(header, "Authorization") {
		h.Set("Authorization", "Bearer "+secret)
		return
	}
	h.Set(header, secret)
}

func (g *Gateway) redactSecrets(msg string) string {
	if g.cfg == nil {
		return msg
	}
	for _, rt := range g.cfg.Routes {
		for _, u := range rt.Upstreams {
			if u.AuthEnv == "" {
				continue
			}
			if secret := os.Getenv(u.AuthEnv); secret != "" {
				msg = strings.ReplaceAll(msg, secret, "[REDACTED]")
			}
		}
	}
	return msg
}

func isRetryableStatus(code int) bool {
	switch code {
	case http.StatusTooManyRequests,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

func singleJoiningSlash(a, b string) string {
	aslash := strings.HasSuffix(a, "/")
	bslash := strings.HasPrefix(b, "/")
	switch {
	case aslash && bslash:
		return a + b[1:]
	case !aslash && !bslash:
		return a + "/" + b
	default:
		return a + b
	}
}

func newRequestID() string {
	var raw [8]byte
	_, _ = rand.Read(raw[:])
	return hex.EncodeToString(raw[:])
}

func writeJSONError(w http.ResponseWriter, status int, message string, reqID string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Request-ID", reqID)
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"error":      message,
		"request_id": reqID,
	})
}

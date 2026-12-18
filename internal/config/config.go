package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"sort"
	"strings"
	"time"
)

// Upstream defines a single backend provider endpoint and its routing rank.
type Upstream struct {
	Name       string   `json:"name"`
	URL        string   `json:"url"`
	AuthEnv    string   `json:"auth_env"`
	AuthHeader string   `json:"auth_header"`
	CostRank   int      `json:"cost_rank"`
	Priority   int      `json:"priority"`
	ParsedURL  *url.URL `json:"-"`
}

// Route maps a URL path prefix to a ranked list of upstream providers.
type Route struct {
	Name        string     `json:"name"`
	PathPrefix  string     `json:"path_prefix"`
	StripPrefix bool       `json:"strip_prefix"`
	Upstreams   []Upstream `json:"upstreams"`
}

// Config holds gateway listener, timeout, circuit breaker, and route settings.
type Config struct {
	ListenAddr              string  `json:"listen_addr"`
	MaxBodyBytes            int64   `json:"max_body_bytes"`
	ResponseHeaderTimeoutMs int     `json:"response_header_timeout_ms"`
	BreakerFailureThreshold int     `json:"breaker_failure_threshold"`
	BreakerResetTimeoutMs   int     `json:"breaker_reset_timeout_ms"`
	Routes                  []Route `json:"routes"`
}

// ResponseHeaderTimeout returns the configured upstream TTFB timeout.
func (c *Config) ResponseHeaderTimeout() time.Duration {
	return time.Duration(c.ResponseHeaderTimeoutMs) * time.Millisecond
}

// BreakerResetTimeout returns the duration an open circuit remains tripped.
func (c *Config) BreakerResetTimeout() time.Duration {
	return time.Duration(c.BreakerResetTimeoutMs) * time.Millisecond
}

// MissingAuthEnvVars returns sorted unique auth_env variable names that are unset.
func (c *Config) MissingAuthEnvVars() []string {
	seen := make(map[string]struct{})
	var missing []string
	for _, r := range c.Routes {
		for _, u := range r.Upstreams {
			if u.AuthEnv == "" {
				continue
			}
			if _, ok := seen[u.AuthEnv]; ok {
				continue
			}
			seen[u.AuthEnv] = struct{}{}
			if os.Getenv(u.AuthEnv) == "" {
				missing = append(missing, u.AuthEnv)
			}
		}
	}
	sort.Strings(missing)
	return missing
}

// Load reads, defaults, and validates a JSON configuration file.
func Load(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	return Parse(raw)
}

// Parse unmarshals, defaults, and validates raw JSON configuration bytes.
func Parse(raw []byte) (*Config, error) {
	var cfg Config
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return nil, fmt.Errorf("parse config json: %w", err)
	}
	if err := validateNumericFields(&cfg); err != nil {
		return nil, err
	}
	applyDefaults(&cfg)
	if err := validate(&cfg); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func validateNumericFields(cfg *Config) error {
	if cfg.MaxBodyBytes < 0 {
		return fmt.Errorf("max_body_bytes must be >= 0, got %d", cfg.MaxBodyBytes)
	}
	if cfg.ResponseHeaderTimeoutMs < 0 {
		return fmt.Errorf("response_header_timeout_ms must be >= 0, got %d", cfg.ResponseHeaderTimeoutMs)
	}
	if cfg.BreakerFailureThreshold < 0 {
		return fmt.Errorf("breaker_failure_threshold must be >= 0, got %d", cfg.BreakerFailureThreshold)
	}
	if cfg.BreakerResetTimeoutMs < 0 {
		return fmt.Errorf("breaker_reset_timeout_ms must be >= 0, got %d", cfg.BreakerResetTimeoutMs)
	}
	return nil
}

func applyDefaults(cfg *Config) {
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = ":8080"
	}
	if cfg.MaxBodyBytes == 0 {
		cfg.MaxBodyBytes = 2 << 20
	}
	if cfg.ResponseHeaderTimeoutMs == 0 {
		cfg.ResponseHeaderTimeoutMs = 15000
	}
	if cfg.BreakerFailureThreshold == 0 {
		cfg.BreakerFailureThreshold = 3
	}
	if cfg.BreakerResetTimeoutMs == 0 {
		cfg.BreakerResetTimeoutMs = 30000
	}
}

func validate(cfg *Config) error {
	if len(cfg.Routes) == 0 {
		return errors.New("config must define at least one route")
	}
	seenPrefixes := make(map[string]string, len(cfg.Routes))
	for i := range cfg.Routes {
		r := &cfg.Routes[i]
		if r.Name == "" || !strings.HasPrefix(r.PathPrefix, "/") {
			return fmt.Errorf("route %d requires name and leading slash path_prefix", i)
		}
		if prev, exists := seenPrefixes[r.PathPrefix]; exists {
			return fmt.Errorf("route %q duplicates path_prefix %q already used by %q", r.Name, r.PathPrefix, prev)
		}
		seenPrefixes[r.PathPrefix] = r.Name

		if len(r.Upstreams) == 0 {
			return fmt.Errorf("route %q requires at least one upstream", r.Name)
		}
		if err := validateUpstreams(r); err != nil {
			return err
		}
	}
	return nil
}

func validateUpstreams(r *Route) error {
	seenNames := make(map[string]struct{}, len(r.Upstreams))
	type rankKey struct {
		costRank int
		priority int
	}
	seenRanks := make(map[rankKey]string, len(r.Upstreams))

	for j := range r.Upstreams {
		u := &r.Upstreams[j]
		if u.Name == "" {
			return fmt.Errorf("route %q upstream %d missing name", r.Name, j)
		}
		if _, dup := seenNames[u.Name]; dup {
			return fmt.Errorf("route %q has duplicate upstream name %q", r.Name, u.Name)
		}
		seenNames[u.Name] = struct{}{}

		rk := rankKey{costRank: u.CostRank, priority: u.Priority}
		if prev, dup := seenRanks[rk]; dup {
			return fmt.Errorf("route %q upstreams %q and %q share duplicate cost_rank=%d priority=%d",
				r.Name, prev, u.Name, u.CostRank, u.Priority)
		}
		seenRanks[rk] = u.Name

		parsed, err := url.Parse(u.URL)
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
			return fmt.Errorf("upstream %q has invalid url %q", u.Name, u.URL)
		}
		u.ParsedURL = parsed
	}
	return nil
}

package config

import (
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestLoadExampleConfig(t *testing.T) {
	cfg, err := Load(filepath.Join("..", "..", "config", "routes.example.json"))
	if err != nil {
		t.Fatalf("expected example config to load cleanly: %v", err)
	}
	if cfg.ListenAddr != ":8080" {
		t.Fatalf("unexpected listen_addr: %q", cfg.ListenAddr)
	}
	if cfg.ResponseHeaderTimeout() != 15*time.Second {
		t.Fatalf("unexpected response header timeout: %v", cfg.ResponseHeaderTimeout())
	}
	if cfg.BreakerResetTimeout() != 30*time.Second {
		t.Fatalf("unexpected breaker reset timeout: %v", cfg.BreakerResetTimeout())
	}
	if len(cfg.Routes) != 2 {
		t.Fatalf("expected 2 routes, got %d", len(cfg.Routes))
	}
}

func TestParseDefaultsAndValidation(t *testing.T) {
	minimal := `{
		"routes": [{
			"name": "ai",
			"path_prefix": "/v1/ai",
			"upstreams": [{"name": "primary", "url": "https://primary.example.com", "cost_rank": 1, "priority": 1}]
		}]
	}`
	cfg, err := Parse([]byte(minimal))
	if err != nil {
		t.Fatalf("unexpected parse error: %v", err)
	}
	if cfg.ListenAddr != ":8080" || cfg.MaxBodyBytes != 2<<20 || cfg.BreakerFailureThreshold != 3 {
		t.Fatalf("defaults not applied: %+v", cfg)
	}

	cases := []struct {
		name    string
		json    string
		wantErr string
	}{
		{
			name:    "invalid json",
			json:    `{`,
			wantErr: "parse config json",
		},
		{
			name:    "negative max_body_bytes",
			json:    `{"max_body_bytes": -1, "routes":[{"name":"a","path_prefix":"/a","upstreams":[{"name":"u","url":"https://a.example.com"}]}]}`,
			wantErr: "max_body_bytes",
		},
		{
			name:    "negative response_header_timeout_ms",
			json:    `{"response_header_timeout_ms": -5, "routes":[{"name":"a","path_prefix":"/a","upstreams":[{"name":"u","url":"https://a.example.com"}]}]}`,
			wantErr: "response_header_timeout_ms",
		},
		{
			name:    "negative breaker_failure_threshold",
			json:    `{"breaker_failure_threshold": -1, "routes":[{"name":"a","path_prefix":"/a","upstreams":[{"name":"u","url":"https://a.example.com"}]}]}`,
			wantErr: "breaker_failure_threshold",
		},
		{
			name:    "negative breaker_reset_timeout_ms",
			json:    `{"breaker_reset_timeout_ms": -10, "routes":[{"name":"a","path_prefix":"/a","upstreams":[{"name":"u","url":"https://a.example.com"}]}]}`,
			wantErr: "breaker_reset_timeout_ms",
		},
		{
			name:    "empty routes",
			json:    `{"routes": []}`,
			wantErr: "at least one route",
		},
		{
			name:    "missing leading slash",
			json:    `{"routes":[{"name":"a","path_prefix":"v1/ai","upstreams":[{"name":"u","url":"https://a.example.com"}]}]}`,
			wantErr: "leading slash",
		},
		{
			name:    "duplicate path_prefix",
			json:    `{"routes":[{"name":"a","path_prefix":"/v1","upstreams":[{"name":"u1","url":"https://a.example.com"}]},{"name":"b","path_prefix":"/v1","upstreams":[{"name":"u2","url":"https://b.example.com"}]}]}`,
			wantErr: "duplicates path_prefix",
		},
		{
			name:    "invalid url scheme",
			json:    `{"routes":[{"name":"a","path_prefix":"/v1","upstreams":[{"name":"u","url":"ftp://a.example.com"}]}]}`,
			wantErr: "invalid url",
		},
		{
			name:    "missing upstream host",
			json:    `{"routes":[{"name":"a","path_prefix":"/v1","upstreams":[{"name":"u","url":"https:///path"}]}]}`,
			wantErr: "invalid url",
		},
		{
			name:    "duplicate upstream name",
			json:    `{"routes":[{"name":"a","path_prefix":"/v1","upstreams":[{"name":"u","url":"https://a.example.com","cost_rank":1},{"name":"u","url":"https://b.example.com","cost_rank":2}]}]}`,
			wantErr: "duplicate upstream name",
		},
		{
			name:    "duplicate cost_rank and priority",
			json:    `{"routes":[{"name":"a","path_prefix":"/v1","upstreams":[{"name":"u1","url":"https://a.example.com","cost_rank":1,"priority":1},{"name":"u2","url":"https://b.example.com","cost_rank":1,"priority":1}]}]}`,
			wantErr: "duplicate cost_rank=1 priority=1",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse([]byte(tc.json))
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected error containing %q, got %v", tc.wantErr, err)
			}
		})
	}
}

func TestLoadMissingFile(t *testing.T) {
	if _, err := Load("does-not-exist.json"); err == nil {
		t.Fatal("expected error for missing file")
	}
}

func TestMissingAuthEnvVars(t *testing.T) {
	t.Setenv("SET_TOKEN_TEST", "present")
	t.Setenv("UNSET_TOKEN_A", "")
	t.Setenv("UNSET_TOKEN_B", "")

	cfg := &Config{
		Routes: []Route{{
			Name:       "r1",
			PathPrefix: "/v1",
			Upstreams: []Upstream{
				{Name: "u1", AuthEnv: "SET_TOKEN_TEST"},
				{Name: "u2", AuthEnv: "UNSET_TOKEN_B"},
				{Name: "u3", AuthEnv: "UNSET_TOKEN_A"},
				{Name: "u4", AuthEnv: "UNSET_TOKEN_A"},
				{Name: "u5", AuthEnv: ""},
			},
		}},
	}
	got := cfg.MissingAuthEnvVars()
	want := []string{"UNSET_TOKEN_A", "UNSET_TOKEN_B"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("expected %v, got %v", want, got)
	}
}

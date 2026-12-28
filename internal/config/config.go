// Package config loads and validates the gateway's YAML configuration.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"net/url"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

type Config struct {
	Listen        string        `yaml:"listen"`
	ControlListen string        `yaml:"control_listen"`
	Policy        string        `yaml:"policy"`
	MaxAttempts   int           `yaml:"max_attempts"`
	MaxBodyBytes  int64         `yaml:"max_body_bytes"`
	Timeouts      Timeouts      `yaml:"timeouts"`
	Breaker       Breaker       `yaml:"breaker"`
	HealthEvery   time.Duration `yaml:"health_every"`
	RedisAddr     string        `yaml:"redis_addr"`
	Tenants       []Tenant      `yaml:"tenants"`
	Replicas      []Replica     `yaml:"replicas"`
}

type Timeouts struct {
	// FirstByte limits how long one attempt may wait for the first token
	// (or for the whole answer, when the client did not ask for streaming).
	FirstByte time.Duration `yaml:"first_byte"`
	// Idle limits the silence between two chunks once data is flowing.
	Idle time.Duration `yaml:"idle"`
	// Shutdown is how long running requests get to finish on SIGTERM.
	Shutdown time.Duration `yaml:"shutdown"`
}

type Breaker struct {
	Failures int           `yaml:"failures"` // consecutive failures that open it
	Cooldown time.Duration `yaml:"cooldown"` // wait before one test request
}

type Tenant struct {
	Name string `yaml:"name"`
	// KeyEnv names the environment variable holding the API key, so that
	// secrets never live in the config file.
	KeyEnv string  `yaml:"key_env"`
	Rate   float64 `yaml:"rate"`  // requests per second
	Burst  int     `yaml:"burst"` // requests allowed at once

	Key string `yaml:"-"`
}

type Replica struct {
	ID          string `yaml:"id"`
	URL         string `yaml:"url"`
	Model       string `yaml:"model"`
	MaxInflight int    `yaml:"max_inflight"`
}

// Load reads path, fills in defaults and resolves API keys from the environment.
func Load(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return Parse(raw, os.Getenv)
}

// Parse is Load without the file system, which keeps it easy to test.
func Parse(raw []byte, getenv func(string) string) (*Config, error) {
	c := &Config{
		Listen:        ":8080",
		ControlListen: "127.0.0.1:9090",
		Policy:        "least_loaded",
		MaxAttempts:   3,
		MaxBodyBytes:  1 << 20,
		HealthEvery:   time.Second,
		Timeouts:      Timeouts{FirstByte: 30 * time.Second, Idle: 15 * time.Second, Shutdown: 20 * time.Second},
		Breaker:       Breaker{Failures: 3, Cooldown: 5 * time.Second},
	}
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true) // a typo in a setting is an error, not a silent default
	if err := dec.Decode(c); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	for i := range c.Tenants {
		c.Tenants[i].Key = getenv(c.Tenants[i].KeyEnv)
	}
	return c, c.validate()
}

func (c *Config) validate() error {
	var errs []error
	bad := func(format string, a ...any) { errs = append(errs, fmt.Errorf(format, a...)) }

	if c.Policy != "least_loaded" && c.Policy != "round_robin" && c.Policy != "latency_aware" {
		bad("policy %q: want least_loaded, round_robin or latency_aware", c.Policy)
	}
	if c.MaxAttempts < 1 {
		bad("max_attempts must be at least 1")
	}
	if c.MaxBodyBytes < 1 {
		bad("max_body_bytes must be positive")
	}
	if c.Timeouts.FirstByte <= 0 || c.Timeouts.Idle <= 0 || c.Timeouts.Shutdown <= 0 || c.HealthEvery <= 0 {
		bad("timeouts and health_every must be positive")
	}
	if c.Breaker.Failures < 1 || c.Breaker.Cooldown <= 0 {
		bad("breaker needs failures >= 1 and a positive cooldown")
	}
	if len(c.Tenants) == 0 {
		bad("at least one tenant is required")
	}
	names, keys := map[string]bool{}, map[string]bool{}
	for _, t := range c.Tenants {
		switch {
		case t.Name == "" || names[t.Name]:
			bad("tenant name %q is empty or repeated", t.Name)
		case t.Key == "":
			bad("tenant %s: environment variable %q is empty", t.Name, t.KeyEnv)
		case keys[t.Key]:
			bad("tenant %s: API key is already used by another tenant", t.Name)
		case t.Rate <= 0 || t.Burst < 1:
			bad("tenant %s: rate and burst must be positive", t.Name)
		}
		names[t.Name], keys[t.Key] = true, true
	}
	if len(c.Replicas) == 0 {
		bad("at least one replica is required")
	}
	ids := map[string]bool{}
	for _, r := range c.Replicas {
		if r.ID == "" || ids[r.ID] {
			bad("replica id %q is empty or repeated", r.ID)
		}
		ids[r.ID] = true
		if u, err := url.Parse(r.URL); err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
			bad("replica %s: bad url %q", r.ID, r.URL)
		}
		if r.Model == "" || r.MaxInflight < 1 {
			bad("replica %s: model and max_inflight are required", r.ID)
		}
	}
	return errors.Join(errs...)
}

package config

import (
	"os"
	"strings"
	"testing"
)

const good = `
tenants: [{name: demo, key_env: K, rate: 5, burst: 5}]
replicas: [{id: r1, url: "http://localhost:1", model: m, max_inflight: 4}]
`

func TestParse(t *testing.T) {
	env := func(string) string { return "secret" }
	c, err := Parse([]byte(good), env)
	if err != nil {
		t.Fatal(err)
	}
	if c.Tenants[0].Key != "secret" || c.MaxAttempts != 3 {
		t.Errorf("key or defaults not applied: %+v", c)
	}
	for name, tc := range map[string]struct{ yaml, want string }{
		"typo":        {good + "polcy: round_robin", "polcy"},
		"bad policy":  {good + "policy: magic", "magic"},
		"no replicas": {"tenants: [{name: a, key_env: K, rate: 1, burst: 1}]", "replica"},
		"shared key":  {strings.Replace(good, "}]", "}, {name: b, key_env: K, rate: 1, burst: 1}]", 1), "already used"},
	} {
		if _, err := Parse([]byte(tc.yaml), env); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: got %v, want an error mentioning %q", name, err, tc.want)
		}
	}
	if _, err := Parse([]byte(good), func(string) string { return "" }); err == nil {
		t.Error("a missing API key must be an error")
	}
}

func TestShippedConfigsAreValid(t *testing.T) {
	for _, f := range []string{"../../deploy/local.yaml", "../../deploy/docker.yaml"} {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := Parse(raw, func(string) string { return "x" }); err != nil {
			t.Errorf("%s: %v", f, err)
		}
	}
}

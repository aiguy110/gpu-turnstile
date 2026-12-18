package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

const routingYAML = `
models:
  bonsai-2-27b:
    slots: 2
    ctxPool: 98304
    displayName: Bonsai 2 27B
    vision: true
    reasoningLevels: [low, high]
    defaultReasoningLevel: high
virtual:
  bonsai-agent: { backend: bonsai-2-27b, maxCtx: 81920 }
  bonsai-mem:
    backend: bonsai-2-27b
    maxCtx: 12288
    defaultMaxTokens: 1024
    inject:
      chat_template_kwargs: { enable_thinking: false }
`

func TestLoadConfigRouting(t *testing.T) {
	cfg, err := loadConfig(writeConfig(t, routingYAML))
	if err != nil {
		t.Fatal(err)
	}
	if m := cfg.Models["bonsai-2-27b"]; m.Slots != 2 || m.CtxPool != 98304 || m.DisplayName != "Bonsai 2 27B" ||
		m.Vision == nil || !*m.Vision || m.Reasoning != nil || len(m.ReasoningLevels) != 2 {
		t.Errorf("models = %+v", cfg.Models)
	}
	mem := cfg.Virtual["bonsai-mem"]
	kw, ok := mem.Inject["chat_template_kwargs"].(map[string]any)
	if mem.Backend != "bonsai-2-27b" || mem.DefaultMaxTokens != 1024 || !ok || kw["enable_thinking"] != false {
		t.Errorf("bonsai-mem = %+v", mem)
	}
}

func TestLoadConfigRoutingValidation(t *testing.T) {
	cases := map[string]string{
		"has no models":          "virtual:\n  v: { backend: nope }\n",
		"exceeds":                "models:\n  m: { slots: 2, ctxPool: 100 }\nvirtual:\n  v: { backend: m, maxCtx: 200 }\n",
		"collides":               "models:\n  m: { slots: 2 }\nvirtual:\n  m: { backend: m }\n",
		"must be >= 0":           "models:\n  m: { slots: -1 }\n",
		"not in reasoningLevels": "models:\n  m: { reasoningLevels: [low], defaultReasoningLevel: high }\n",
	}
	for want, body := range cases {
		if _, err := loadConfig(writeConfig(t, body)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: err = %v", want, err)
		}
	}
}

func TestLoadConfigNodes(t *testing.T) {
	p := writeConfig(t, "nodes:\n  - { name: desk, token: t1 }\n")
	cfg, err := loadConfig(p)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.NodeTimeoutSeconds != 60 || cfg.NodesDB != filepath.Join(filepath.Dir(p), "nodes.db") {
		t.Errorf("defaults: timeout %d db %q", cfg.NodeTimeoutSeconds, cfg.NodesDB)
	}
	cases := map[string]string{
		"empty name":         "nodes:\n  - { token: t1 }\n",
		"duplicate name":     "nodes:\n  - { name: a, token: t1 }\n  - { name: a, token: t2 }\n",
		"empty token":        "nodes:\n  - { name: a }\n",
		"shared with":        "nodes:\n  - { name: a, token: t1 }\n  - { name: b, token: t1 }\n",
		"also an API key":    "keys:\n  - { name: k, priority: 1, key: t1 }\nnodes:\n  - { name: a, token: t1 }\n",
		"must not contain /": "nodes:\n  - { name: a/b, token: t1 }\n",
	}
	for want, body := range cases {
		if _, err := loadConfig(writeConfig(t, body)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: err = %v", want, err)
		}
	}
}

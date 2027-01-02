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
	mem := cfg.Virtual["bonsai-mem"]
	kw, ok := mem.Inject["chat_template_kwargs"].(map[string]any)
	if mem.Backend != "bonsai-2-27b" || mem.DefaultMaxTokens != 1024 || !ok || kw["enable_thinking"] != false {
		t.Errorf("bonsai-mem = %+v", mem)
	}
}

func TestLoadConfigRoutingValidation(t *testing.T) {
	cases := map[string]string{
		"backend is required": "virtual:\n  v: { maxCtx: 10 }\n",
		"itself":              "virtual:\n  v: { backend: v }\n",
		"must be >= 0":        "virtual:\n  v: { backend: m, maxCtx: -1 }\n",
		// llama-swap is gone: its blocks must not be silently ignored.
		"llamaSwap: is no longer supported": "llamaSwap: { baseURL: http://localhost:11434 }\n",
		"models: is no longer supported":    "models:\n  m: { slots: 2 }\n",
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
		"for rented nodes":   "nodes:\n  - { name: rented-job-1, token: t1 }\n",
	}
	for want, body := range cases {
		if _, err := loadConfig(writeConfig(t, body)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: err = %v", want, err)
		}
	}
}

func TestLoadConfigIrohOptIn(t *testing.T) {
	p := writeConfig(t, "listen: 127.0.0.1:8080\n")
	cfg, err := loadConfig(p)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Iroh.Enabled {
		t.Fatal("iroh enabled without config")
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(p), "iroh.key")); !os.IsNotExist(err) {
		t.Fatalf("unexpected key on disk: %v", err)
	}
}

func TestLoadConfigUpstreams(t *testing.T) {
	const upstreams = "upstreams:\n  prov: { url: https://prov.example/api/v1, keyFile: prov.key }\n"
	p := writeConfig(t, upstreams+"upstreamModels:\n  m: { at: [{ upstream: prov, model: org/m }], wait: 0 }\n")
	if _, err := loadConfig(p); err == nil || !strings.Contains(err.Error(), "keyFile") {
		t.Errorf("missing key file: err = %v", err)
	}
	if err := os.WriteFile(filepath.Join(filepath.Dir(p), "prov.key"), []byte("sk-1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := loadConfig(p)
	if err != nil {
		t.Fatal(err)
	}
	if m := cfg.UpstreamModels["m"]; cfg.Upstreams["prov"].Key != "sk-1" || m.Wait == nil || *m.Wait != 0 || m.At[0].Model != "org/m" {
		t.Errorf("upstreams %+v models %+v", cfg.Upstreams, cfg.UpstreamModels)
	}

	for want, body := range map[string]string{
		"not in upstreams":         "upstreamModels:\n  m: { at: [{ upstream: x, model: y }] }\n",
		"at must name an upstream": "upstreamModels:\n  m: { wait: 3 }\n",
		"map its backend":          upstreams + "virtual:\n  v: { backend: m }\nupstreamModels:\n  v: { at: [{ upstream: prov, model: y }] }\n",
		"http(s) URL":              "upstreams:\n  prov: { url: prov.example, keyFile: k }\n",
		"not a usable name":        "upstreams:\n  cluster: { url: https://x, keyFile: k }\n",
		"keys.k: upstream must be": "keys:\n  - { name: k, key: s, upstream: maybe }\n",
		"virtual.v: upstream must": "virtual:\n  v: { backend: m, upstream: forbid }\n",
	} {
		if _, err := loadConfig(writeConfig(t, body)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: err = %v", want, err)
		}
	}
}

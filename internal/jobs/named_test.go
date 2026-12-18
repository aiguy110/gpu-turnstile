package jobs

import (
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/types"
)

func writeSpecs(t *testing.T, files map[string]string) *Specs {
	t.Helper()
	dir := t.TempDir()
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return &Specs{Dir: dir}
}

const llmSpec = `
kind: service
image: llama
command: [llama-server, --port, "8080"]
time: { max_s: 86400, max_idle_s: 600 }
ports: [{ name: api, container: 8080, proto: http }]
ready: { http: /health }
model:
  slots: 2
  ctx_pool: 65536
  reasoning: true
  reasoning_levels: [low, high]
  default_reasoning_level: high
`

func TestNamedSpecSubmission(t *testing.T) {
	specs := writeSpecs(t, map[string]string{
		"batchy.yaml": "image: busybox\ncommand: [\"true\"]\ntime: {max_s: 60}\nmax_wait: 60\nlabels: {team: a}\n",
		"model.yaml":  llmSpec,
	})
	exec := newFakeExec(writeOutput)
	h := newHarness(t, exec, func(c *Config) { c.Specs = specs })

	j := h.submit(daveKey, `{"spec": "batchy", "max_wait": 120, "labels": {"run": "7"}}`)
	if j.Spec.Named != "batchy" || j.Spec.Image != "busybox" || j.Spec.MaxWait != 120 ||
		j.Spec.Labels["team"] != "a" || j.Spec.Labels["run"] != "7" {
		t.Fatalf("job spec = %+v", j.Spec)
	}
	h.waitState(j.ID, StateSucceeded)
	if got := exec.startedSpecs()[0].Image; !strings.HasPrefix(got, "busybox@") {
		t.Fatalf("ran image %q", got)
	}

	for body, want := range map[string]string{
		`{"spec": "batchy", "image": "alpine"}`: "may set only",
		`{"spec": "nope"}`:                      "no such named spec",
		`{"spec": "../batchy"}`:                 "no such named spec",
		`{"spec": "model"}`:                     "started on demand through /v1",
	} {
		resp, b := h.do("POST", "/jobs", aliceKey, body)
		if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(b), want) {
			t.Errorf("%s: %d %s, want 400 with %q", body, resp.StatusCode, b, want)
		}
	}
}

func TestNamedSpecFiles(t *testing.T) {
	specs := writeSpecs(t, map[string]string{
		"qwen3.6-27b.yaml": llmSpec,
		"broken.yaml":      "image: busybox\ntime: {max_s: 60}\nmax_s: 60\n",
		"notes.txt":        "ignored",
	})
	ns, err := specs.Get("qwen3.6-27b")
	if err != nil {
		t.Fatal(err)
	}
	if m := ns.Model; m == nil || m.ServedName != "qwen3.6-27b" || m.Port != "api" || m.Slots != 2 || m.Reasoning == nil || !*m.Reasoning {
		t.Fatalf("model = %+v", ns.Model)
	}
	if _, err := specs.Get("absent"); !errors.Is(err, ErrNoSpec) {
		t.Fatalf("absent: %v", err)
	}

	h := newHarness(t, newFakeExec(writeOutput), func(c *Config) { c.Specs = specs })
	_, b := h.do("GET", "/jobs/specs", "", "")
	var list []NamedSpec
	if err := json.Unmarshal(b, &list); err != nil {
		t.Fatal(err)
	}
	if len(list) != 2 || list[0].Name != "broken" || !strings.Contains(list[0].Error, "max_s") ||
		list[1].Name != "qwen3.6-27b" || list[1].Error != "" {
		t.Fatalf("GET /jobs/specs = %s", b)
	}
}

func TestNamedSpecValidation(t *testing.T) {
	model := func(old, new string) string { return strings.Replace(llmSpec, old, new, 1) }
	for name, tc := range map[string]struct{ body, want string }{
		"refers to a spec": {"spec: other\nimage: x\ntime: {max_s: 1}\n", "another spec"},
		"idempotency key":  {"image: x\ntime: {max_s: 1}\nidempotency_key: k\n", "idempotency_key"},
		"invalid job spec": {"time: {max_s: 1}\n", "image is required"},
		"model on a batch": {model("kind: service", "kind: batch"), "kind: service"},
		"model unready":    {model("ready: { http: /health }", ""), "ready check"},
		"model port":       {model("model:", "model:\n  port: metrics"), `port "metrics"`},
		"two ports": {strings.NewReplacer("proto: http }]", "proto: http }, { name: m, container: 9090 }]",
			"/health }", "/health, port: api }").Replace(llmSpec), "port must name"},
		"default level":  {model("default_reasoning_level: high", "default_reasoning_level: max"), "not in reasoning_levels"},
		"negative slots": {model("slots: 2", "slots: -1"), "negative"},
		"unknown field":  {model("slots: 2", "slot: 2"), "unknown field"},
	} {
		t.Run(name, func(t *testing.T) {
			specs := writeSpecs(t, map[string]string{"s.yaml": tc.body})
			_, err := specs.Get("s")
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestModelJobEvictedWhenIdle(t *testing.T) {
	fastPortChecks(t)
	specs := writeSpecs(t, map[string]string{"llm.yaml": llmSpec})
	var exec *fakeExec
	exec = newFakeExec(httpService(t, &exec, 0))
	h := newHarness(t, exec, func(c *Config) { c.Specs = specs })

	j, _, err := h.mgr.Submit(types.KeyInfo{Name: "turnstile", Priority: 10}, Spec{Named: "llm"})
	if err != nil {
		t.Fatal(err)
	}
	if j.Model == nil || j.Model.Slots != 2 {
		t.Fatalf("job model = %+v", j.Model)
	}
	h.waitReady(j.ID)
	if s := h.sched.Snapshot(); len(s.Holders) != 1 || s.Holders[0].Model != "llm" {
		t.Fatalf("model job should hold the GPU serving llm: %+v", s.Holders)
	}

	// An idle model job is evicted for a higher-priority lease.
	l := h.sched.Acquire(types.AcquireSpec{ID: "l", Name: "alice", Priority: 50, Kind: types.KindLease,
		StartBy: time.Now().Add(time.Minute)})
	defer l.Release()
	done := h.waitState(j.ID, StateSucceeded)
	if done.ReasonCode != ReasonEvicted || done.Attempt != 1 || done.Preemptions != 0 {
		t.Fatalf("evicted job = %s %s attempt %d preemptions %d", done.ReasonCode, done.Reason, done.Attempt, done.Preemptions)
	}
	select {
	case <-l.Granted():
	case <-time.After(5 * time.Second):
		t.Fatal("lease not granted after the eviction")
	}
}

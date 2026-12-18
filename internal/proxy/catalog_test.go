package proxy

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/jobs"
	"github.com/aiguy110/gpu-turnstile/internal/router/routertest"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// catalogHandler builds a proxy whose GPU is held by someone else (the ticket
// is never granted) and whose upstream counts hits, with bonsai's job ready.
func catalogHandler(t *testing.T) (*Handler, *fakeScheduler, *int32) {
	t.Helper()
	var hits int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
	}))
	t.Cleanup(upstream.Close)
	sched := &fakeScheduler{ticket: newFakeTicket(false)}
	f := routertest.New(routertest.WriteSpecs(t, map[string]string{
		"bonsai": routertest.ModelSpec + `  slots: 2
  ctx_pool: 98304
  display_name: Bonsai
  max_output_tokens: 32768
  vision: true
  reasoning: true
  reasoning_levels: [low, high]
  default_reasoning_level: high
resources: { vram_mb: 20000 }
`,
		"plain":  routertest.ModelSpec,
		"batchy": "image: busybox\ncommand: [\"true\"]\ntime: {max_s: 60}\n",
	}), "")
	now := time.Now()
	f.Set(jobs.Job{ID: "bonsai-job", Spec: jobs.Spec{Named: "bonsai"}, Model: &jobs.Model{Port: "api"},
		State: jobs.StateRunning, StartedAt: now.Add(-time.Minute), ReadyAt: now,
		Endpoints: map[string]string{"api": strings.TrimPrefix(upstream.URL, "http://")}})
	routing := types.RoutingCfg{
		Virtual: map[types.Model]types.VirtualModelCfg{
			"bonsai-mem": {Backend: "bonsai", MaxCtx: 12288, Reasoning: new(false)},
			"orphan":     {Backend: "batchy"},
		},
	}
	return handlerOver(t, sched, &fakeKeyStore{}, f, routing, nil), sched, &hits
}

// GET /v1/models used to queue as an LLM request for model "", so it waited
// behind the GPU holder and evicted the warm model. It must answer from the
// configuration without the scheduler or the upstream.
func TestModelsListAnswersWithoutScheduler(t *testing.T) {
	h, sched, hits := catalogHandler(t)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/models", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body)
	}
	if sched.acquired != 0 || atomic.LoadInt32(hits) != 0 {
		t.Fatalf("acquired %d, upstream hits %d; want neither", sched.acquired, *hits)
	}
	var list struct {
		Object string           `json:"object"`
		Data   []map[string]any `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &list); err != nil {
		t.Fatal(err)
	}
	var ids []string
	rows := map[string]map[string]any{}
	for _, r := range list.Data {
		ids = append(ids, r["id"].(string))
		rows[r["id"].(string)] = r
	}
	if want := []string{"bonsai", "plain", "bonsai-mem"}; list.Object != "list" || len(ids) != 3 ||
		ids[0] != want[0] || ids[1] != want[1] || ids[2] != want[2] {
		t.Fatalf("object %q ids %v, want list %v", list.Object, ids, want)
	}

	b := rows["bonsai"]
	if b["context_length"] != 49152.0 || b["max_output_tokens"] != 32768.0 || b["reasoning"] != true ||
		b["default_reasoning_level"] != "high" || b["metadata"].(map[string]any)["display_name"] != "Bonsai" {
		t.Errorf("bonsai row = %v", b)
	}
	if m := b["input_modalities"].([]any); len(m) != 2 || m[1] != "image" {
		t.Errorf("bonsai input_modalities = %v", m)
	}
	if ts := b["turnstile"].(map[string]any); ts["state"] != "ready" || ts["warm"] != true || ts["ready_in_s"] != 0.0 || ts["vram_mb"] != 20000.0 {
		t.Errorf("bonsai turnstile = %v", ts)
	}

	// Unset metadata is left out so clients use their own defaults.
	p := rows["plain"]
	for _, k := range []string{"context_length", "input_modalities", "reasoning", "metadata"} {
		if _, ok := p[k]; ok {
			t.Errorf("plain has %s: %v", k, p)
		}
	}
	if ts := p["turnstile"].(map[string]any); ts["state"] != "cold" || ts["warm"] != false {
		t.Errorf("plain turnstile = %v", ts)
	}

	// A virtual model: its own context limit, reasoning override, the
	// backend's state, no inherited display name.
	v := rows["bonsai-mem"]
	_, levels := v["supported_reasoning_levels"]
	_, meta := v["metadata"]
	if v["context_length"] != 12288.0 || v["max_output_tokens"] != 12288.0 || v["reasoning"] != false || levels || meta {
		t.Errorf("bonsai-mem row = %v", v)
	}
	if ts := v["turnstile"].(map[string]any); ts["state"] != "ready" || ts["backend"] != "bonsai" {
		t.Errorf("bonsai-mem turnstile = %v", ts)
	}
}

func TestModelRetrieveAndMethods(t *testing.T) {
	h, sched, _ := catalogHandler(t)
	if _, err := h.models.Ensure("plain", 1, time.Time{}); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		method, path string
		code         int
		state        string
	}{
		{http.MethodGet, "/v1/models/plain", http.StatusOK, "queued"},
		{http.MethodGet, "/v1/models/batchy", http.StatusNotFound, ""},
		{http.MethodGet, "/v1/models/orphan", http.StatusNotFound, ""},
		{http.MethodGet, "/v1/models/bonsai-mem", http.StatusOK, "ready"},
		{http.MethodGet, "/v1/models/nope", http.StatusNotFound, ""},
		{http.MethodPost, "/v1/models", http.StatusMethodNotAllowed, ""},
	}
	for _, c := range cases {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(c.method, c.path, nil))
		if rec.Code != c.code {
			t.Errorf("%s %s: status %d, want %d", c.method, c.path, rec.Code, c.code)
			continue
		}
		if c.state == "" {
			continue
		}
		var row struct {
			Turnstile struct{ State string } `json:"turnstile"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &row); err != nil || row.Turnstile.State != c.state {
			t.Errorf("%s: state %q (err %v), want %q", c.path, row.Turnstile.State, err, c.state)
		}
	}
	if sched.acquired != 0 {
		t.Errorf("acquired %d, want 0", sched.acquired)
	}
}

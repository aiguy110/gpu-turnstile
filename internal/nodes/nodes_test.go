package nodes

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/node"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

var gpu = node.GPUInfo{UUID: "GPU-1", Name: "Test GPU", DriverVersion: "1.0", TotalMiB: 8192, FreeMiB: 8000}

type clock struct{ t time.Time }

func (c *clock) now() time.Time { return c.t }

func newTestHandler(t *testing.T, path string) (*Handler, *clock) {
	t.Helper()
	reg, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { reg.Close() })
	cfg := []types.NodeCfg{{Name: "desk", Token: "desk-token"}, {Name: "laptop", Token: "laptop-token"}}
	h := NewHandler(reg, cfg, 60*time.Second, quiet)
	c := &clock{t: time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)}
	h.now = c.now
	return h, c
}

func put(t *testing.T, h http.Handler, name, token string, rep Report) *httptest.ResponseRecorder {
	t.Helper()
	body, _ := json.Marshal(rep)
	req := httptest.NewRequest(http.MethodPut, "/nodes/"+name, strings.NewReader(string(body)))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w
}

func list(t *testing.T, h http.Handler) map[string]NodeStatus {
	t.Helper()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/nodes", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("GET /api/nodes = %d %s", w.Code, w.Body)
	}
	var resp struct{ Nodes []NodeStatus }
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	out := map[string]NodeStatus{}
	for _, n := range resp.Nodes {
		out[n.Name] = n
	}
	return out
}

func TestReportAuth(t *testing.T) {
	h, _ := newTestHandler(t, filepath.Join(t.TempDir(), "nodes.db"))
	rep := Report{Hostname: "desk-host", Version: "v1", GPUs: []node.GPUInfo{gpu}}
	cases := []struct {
		name, node, token string
		want              int
	}{
		{"right token", "desk", "desk-token", http.StatusOK},
		{"wrong token", "desk", "nope", http.StatusUnauthorized},
		{"other node's token", "desk", "laptop-token", http.StatusUnauthorized},
		{"API key", "desk", "sk-turnstile-0123456789abcdef", http.StatusUnauthorized},
		{"no token", "desk", "", http.StatusUnauthorized},
		{"unknown node", "ghost", "desk-token", http.StatusUnauthorized},
	}
	for _, c := range cases {
		w := put(t, h, c.node, c.token, rep)
		if w.Code != c.want {
			t.Errorf("%s: status %d, want %d (%s)", c.name, w.Code, c.want, w.Body)
		}
		if c.want == http.StatusUnauthorized && !strings.Contains(w.Body.String(), `"error"`) {
			t.Errorf("%s: body %s has no JSON error", c.name, w.Body)
		}
	}
	if got := list(t, h)["desk"].Status; got != StatusOnline {
		t.Errorf("desk status = %q", got)
	}
	if _, ok := list(t, h)["ghost"]; ok {
		t.Error("unknown node was registered")
	}
}

func TestReportReplyAndUpsert(t *testing.T) {
	h, c := newTestHandler(t, filepath.Join(t.TempDir(), "nodes.db"))
	first := c.t
	w := put(t, h, "desk", "desk-token", Report{Hostname: "h1", Version: "v1", GPUs: []node.GPUInfo{gpu}})
	var reply struct {
		HeartbeatS int `json:"heartbeat_s"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &reply); err != nil || reply.HeartbeatS != 20 {
		t.Fatalf("reply %s (err %v), want heartbeat_s 20", w.Body, err)
	}
	c.t = c.t.Add(10 * time.Second)
	put(t, h, "desk", "desk-token", Report{Hostname: "h2", Version: "v2", ProbeError: "nvidia-smi: not found"})
	got := list(t, h)["desk"]
	if !got.FirstSeen.Equal(first) || !got.LastSeen.Equal(c.t) {
		t.Errorf("first_seen %v last_seen %v, want %v %v", got.FirstSeen, got.LastSeen, first, c.t)
	}
	if got.Hostname != "h2" || got.Version != "v2" || len(got.GPUs) != 0 || got.ProbeError != "nvidia-smi: not found" {
		t.Errorf("record = %+v", got)
	}
}

func TestStatus(t *testing.T) {
	h, c := newTestHandler(t, filepath.Join(t.TempDir(), "nodes.db"))
	put(t, h, "desk", "desk-token", Report{Hostname: "h", GPUs: []node.GPUInfo{gpu}})
	c.t = c.t.Add(60 * time.Second)
	nodes := list(t, h)
	if nodes["desk"].Status != StatusOnline || nodes["laptop"].Status != StatusNever {
		t.Errorf("at timeout: desk %q laptop %q", nodes["desk"].Status, nodes["laptop"].Status)
	}
	if nodes["laptop"].GPUs == nil || !nodes["laptop"].LastSeen.IsZero() {
		t.Errorf("never-seen laptop = %+v", nodes["laptop"])
	}
	c.t = c.t.Add(time.Second)
	if got := list(t, h)["desk"].Status; got != StatusLost {
		t.Errorf("past timeout: desk %q, want lost", got)
	}
	put(t, h, "desk", "desk-token", Report{Hostname: "h", GPUs: []node.GPUInfo{gpu}})
	if got := list(t, h)["desk"].Status; got != StatusOnline {
		t.Errorf("after report: desk %q, want online", got)
	}
}

func TestListSorted(t *testing.T) {
	reg, err := Open(filepath.Join(t.TempDir(), "nodes.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer reg.Close()
	h := NewHandler(reg, []types.NodeCfg{{Name: "zeta", Token: "z"}, {Name: "alpha", Token: "a"}}, time.Minute, quiet)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/nodes", nil))
	var resp struct{ Nodes []NodeStatus }
	json.Unmarshal(w.Body.Bytes(), &resp)
	if len(resp.Nodes) != 2 || resp.Nodes[0].Name != "alpha" || resp.Nodes[1].Name != "zeta" {
		t.Errorf("nodes = %+v", resp.Nodes)
	}
}

func TestPersistence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nodes.db")
	reg, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	seen := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	if _, existed, err := reg.Upsert("desk", Report{Hostname: "h", Version: "v", GPUs: []node.GPUInfo{gpu}}, seen); err != nil || existed {
		t.Fatalf("upsert: existed %v err %v", existed, err)
	}
	reg.Close()

	reg, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reg.Close()
	recs, err := reg.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 1 || recs[0].Name != "desk" || len(recs[0].GPUs) != 1 || recs[0].GPUs[0] != gpu || !recs[0].FirstSeen.Equal(seen) {
		t.Errorf("after reopen: %+v", recs)
	}
	prev, existed, err := reg.Upsert("desk", Report{Hostname: "h"}, seen.Add(time.Hour))
	if err != nil || !existed || !prev.LastSeen.Equal(seen) {
		t.Errorf("second upsert: prev %+v existed %v err %v", prev, existed, err)
	}
}

// fakeTime is a clock that advances only when the agent sleeps.
type fakeTime struct {
	mu     sync.Mutex
	t      time.Time
	sleeps []time.Duration
}

func (f *fakeTime) now() time.Time { f.mu.Lock(); defer f.mu.Unlock(); return f.t }

func (f *fakeTime) sleep(_ context.Context, d time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sleeps = append(f.sleeps, d)
	f.t = f.t.Add(d)
	return nil
}

func TestAgentHeartbeatAndUnauthorized(t *testing.T) {
	var reports []Report
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut || r.URL.Path != "/nodes/desk" || r.Header.Get("Authorization") != "Bearer tok" {
			t.Errorf("request %s %s auth %q", r.Method, r.URL.Path, r.Header.Get("Authorization"))
		}
		var rep Report
		json.NewDecoder(r.Body).Decode(&rep)
		reports = append(reports, rep)
		switch len(reports) {
		case 1, 2:
			writeJSON(w, http.StatusOK, map[string]int{"heartbeat_s": 7})
		case 3:
			writeError(w, http.StatusServiceUnavailable, "restarting")
		case 4:
			writeJSON(w, http.StatusOK, map[string]int{"heartbeat_s": 9})
		default:
			writeError(w, http.StatusUnauthorized, "unknown node or wrong node token")
		}
	}))
	defer srv.Close()
	probes := 0
	ft := &fakeTime{}
	a := &Agent{
		Controller: srv.URL + "/", Name: "desk", Token: "tok", Hostname: "desk-host", Version: "v1",
		Probe: func(context.Context) ([]node.GPUInfo, error) { probes++; return []node.GPUInfo{gpu}, nil },
		Log:   quiet, now: ft.now, sleep: ft.sleep,
	}
	err := a.Run(context.Background())
	if !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("Run = %v, want ErrUnauthorized", err)
	}
	want := []time.Duration{7 * time.Second, 7 * time.Second, retryMin, 9 * time.Second}
	if len(ft.sleeps) != len(want) {
		t.Fatalf("sleeps = %v, want %v", ft.sleeps, want)
	}
	for i := range want {
		if ft.sleeps[i] != want[i] {
			t.Errorf("sleeps = %v, want %v", ft.sleeps, want)
		}
	}
	if probes != 1 {
		t.Errorf("probed %d times, want once", probes)
	}
	if r := reports[0]; r.Hostname != "desk-host" || r.Version != "v1" || len(r.GPUs) != 1 || r.ProbeError != "" {
		t.Errorf("report = %+v", r)
	}
}

func TestAgentRetriesFailedProbe(t *testing.T) {
	var reports []Report
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var rep Report
		json.NewDecoder(r.Body).Decode(&rep)
		reports = append(reports, rep)
		if len(reports) > 12 {
			writeError(w, http.StatusUnauthorized, "stop")
			return
		}
		writeJSON(w, http.StatusOK, map[string]int{"heartbeat_s": 20})
	}))
	defer srv.Close()
	ft := &fakeTime{}
	var probeTimes []time.Duration
	a := &Agent{
		Controller: srv.URL, Name: "desk", Token: "tok",
		Probe: func(context.Context) ([]node.GPUInfo, error) {
			probeTimes = append(probeTimes, ft.now().Sub(time.Time{}))
			if len(probeTimes) < 3 {
				return nil, errors.New("driver mismatch")
			}
			return []node.GPUInfo{gpu}, nil
		},
		Log: quiet, now: ft.now, sleep: ft.sleep,
	}
	a.Run(context.Background())
	// Probe at 0 fails (next at >= 30 s), at 40 s fails (next at >= 100 s),
	// at 100 s succeeds; after that never again.
	want := []time.Duration{0, 40 * time.Second, 100 * time.Second}
	if len(probeTimes) != len(want) || probeTimes[1] != want[1] || probeTimes[2] != want[2] {
		t.Errorf("probes at %v, want %v", probeTimes, want)
	}
	if r := reports[0]; r.ProbeError != "driver mismatch" || r.GPUs == nil || len(r.GPUs) != 0 {
		t.Errorf("first report = %+v", r)
	}
	if r := reports[len(reports)-1]; r.ProbeError != "" || len(r.GPUs) != 1 {
		t.Errorf("last report = %+v", r)
	}
}

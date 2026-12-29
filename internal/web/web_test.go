package web

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	activitystore "github.com/aiguy110/gpu-turnstile/internal/activity"
	"github.com/aiguy110/gpu-turnstile/internal/keys"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// ---- fakes ----

type fakeScheduler struct {
	snap    types.QueueSnapshot
	history []types.HoldRecord
}

func (f *fakeScheduler) Acquire(spec types.AcquireSpec) types.Ticket { return nil }
func (f *fakeScheduler) Snapshot() types.QueueSnapshot               { return f.snap }
func (f *fakeScheduler) CanStart(types.AcquireSpec, ...types.AcquireSpec) types.Start {
	return types.StartNow
}
func (f *fakeScheduler) EstimateStart(types.AcquireSpec) (time.Time, bool) { return time.Now(), true }
func (f *fakeScheduler) History(time.Time) []types.HoldRecord              { return f.history }
func (f *fakeScheduler) Shutdown(ctx context.Context) error                { return nil }

func newTestHandler(t *testing.T, sched types.Scheduler) *Handler {
	t.Helper()
	return New(sched, newKeys(t), nil)
}

const configKey = "tk-from-the-config-file-c0nf"

func newKeys(t *testing.T) *keys.Store {
	t.Helper()
	ks, err := keys.Open(filepath.Join(t.TempDir(), "keys.db"), []types.KeyInfo{{Name: "pi", Priority: 40, Key: configKey}}, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ks.Close() })
	return ks
}

// ---- tests ----

func TestQueueSnapshotJSON(t *testing.T) {
	enq := time.Date(2026, 7, 10, 12, 0, 0, 0, time.UTC)
	snap := types.QueueSnapshot{
		Holder: &types.TicketStatus{
			ID: "h1", Name: "pi", Priority: 5, Kind: types.KindLease,
			State: types.StateGranted, Position: 0,
		},
		Pending: []types.TicketStatus{
			{ID: "w1", Name: "bob", Priority: 3, Kind: types.KindLLM, Model: "qwen",
				State: types.StateQueued, Position: 1, EnqueuedAt: enq},
		},
		UpdatedAt: enq,
	}
	h := newTestHandler(t, &fakeScheduler{snap: snap})

	req := httptest.NewRequest(http.MethodGet, "/api/queue", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("content-type = %q", ct)
	}
	var got types.QueueSnapshot
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got.Holder == nil || got.Holder.Name != "pi" || got.Holder.Kind != types.KindLease {
		t.Fatalf("holder mismatch: %+v", got.Holder)
	}
	if len(got.Pending) != 1 || got.Pending[0].Name != "bob" || got.Pending[0].Position != 1 {
		t.Fatalf("pending mismatch: %+v", got.Pending)
	}
}

// The console renders the VRAM bar and holder tags straight from the
// snapshot, so the JSON field names it reads must stay as they are.
func TestQueueSnapshotVRAMAndTags(t *testing.T) {
	snap := types.QueueSnapshot{
		Holders: []types.TicketStatus{
			{ID: "j1", Name: "train", Kind: types.KindJob, State: types.StateGranted, VRAMMB: 2048, Preemptible: true, Backfilled: true},
		},
		VRAM: &types.VRAMStatus{TotalMB: 10240, ResidentMB: 4000, ReserveMB: 512, PackedMB: 2048, FreeMB: 3680},
	}
	h := newTestHandler(t, &fakeScheduler{snap: snap})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/queue", nil))
	var got map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	vram, _ := got["vram"].(map[string]any)
	for _, k := range []string{"total_mb", "resident_mb", "reserve_mb", "packed_mb", "free_mb"} {
		if _, ok := vram[k]; !ok {
			t.Fatalf("vram missing %q: %s", k, rec.Body.String())
		}
	}
	holders, _ := got["holders"].([]any)
	if len(holders) != 1 {
		t.Fatalf("holders: %s", rec.Body.String())
	}
	h0 := holders[0].(map[string]any)
	if h0["vram_mb"] != float64(2048) || h0["preemptible"] != true || h0["backfilled"] != true {
		t.Fatalf("holder tags missing: %v", h0)
	}
}

func TestActivityListAndDetail(t *testing.T) {
	store, err := activitystore.New(types.ActivityCfg{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	store.Begin(types.LLMActivity{ID: "req-1", Name: "pi", Model: "qwen", Prompt: "hello", Output: "full output", EnqueuedAt: time.Now()})
	ks := newKeys(t)
	if err := ks.SetAdminPassword("correct horse"); err != nil {
		t.Fatal(err)
	}
	session, err := ks.Login("correct horse")
	if err != nil {
		t.Fatal(err)
	}
	h := NewObserved(&fakeScheduler{}, ks, store, nil)

	for _, path := range []string{"/api/activity", "/api/activity/req-1"} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.AddCookie(&http.Cookie{Name: sessionCookie, Value: session})
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "req-1") || !strings.Contains(rec.Body.String(), "hello") {
			t.Fatalf("GET %s: status=%d body=%s", path, rec.Code, rec.Body.String())
		}
		if path == "/api/activity" && strings.Contains(rec.Body.String(), "full output") {
			t.Fatalf("list endpoint included full output: %s", rec.Body.String())
		}
		if path != "/api/activity" && !strings.Contains(rec.Body.String(), "full output") {
			t.Fatalf("detail endpoint omitted output: %s", rec.Body.String())
		}
	}
}

func TestHistoryWindow(t *testing.T) {
	h := newTestHandler(t, &fakeScheduler{history: []types.HoldRecord{{ID: "hold-1", Name: "pi", StartedAt: time.Now().Add(-time.Minute), EndedAt: time.Now()}}})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/history?window=1h", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "hold-1") {
		t.Fatalf("history response: status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestIndexHTML(t *testing.T) {
	h := newTestHandler(t, &fakeScheduler{})

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
		t.Fatalf("content-type = %q, want text/html", ct)
	}
	if !strings.Contains(rec.Body.String(), "turnstile") {
		t.Fatalf("index HTML did not contain expected content")
	}
}

func TestQueueStreamSSE(t *testing.T) {
	snap := types.QueueSnapshot{Pending: []types.TicketStatus{{ID: "w1", Name: "bob", Model: "qwen"}}, UpdatedAt: time.Now()}
	h := newTestHandler(t, &fakeScheduler{snap: snap})

	srv := httptest.NewServer(h)
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/api/queue/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("content-type = %q, want text/event-stream", ct)
	}

	// Read the first data event (sent immediately on connect).
	reader := bufio.NewReader(resp.Body)
	deadline := time.Now().Add(1500 * time.Millisecond)
	var dataLine string
	for time.Now().Before(deadline) {
		line, err := reader.ReadString('\n')
		if strings.HasPrefix(line, "data: ") {
			dataLine = strings.TrimSpace(strings.TrimPrefix(line, "data: "))
			break
		}
		if err == io.EOF {
			break
		}
	}
	cancel()

	if dataLine == "" {
		t.Fatalf("no data event received")
	}
	var got types.QueueSnapshot
	if err := json.Unmarshal([]byte(dataLine), &got); err != nil {
		t.Fatalf("data event was not valid snapshot JSON: %v (%q)", err, dataLine)
	}
	if len(got.Pending) != 1 || got.Pending[0].Model != "qwen" {
		t.Fatalf("stream snapshot mismatch: %+v", got)
	}
}

package web

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	activitystore "github.com/aiguy110/gpu-turnstile/internal/activity"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// ---- fakes ----

type fakeScheduler struct {
	snap    types.QueueSnapshot
	history []types.HoldRecord
}

func (f *fakeScheduler) Acquire(spec types.AcquireSpec) types.Ticket { return nil }
func (f *fakeScheduler) Snapshot() types.QueueSnapshot               { return f.snap }
func (f *fakeScheduler) EstimateStart(types.AcquireSpec) time.Time   { return time.Now() }
func (f *fakeScheduler) History(time.Time) []types.HoldRecord        { return f.history }
func (f *fakeScheduler) Warm() types.WarmState                       { return types.WarmState{} }
func (f *fakeScheduler) Shutdown(ctx context.Context) error          { return nil }

type fakeKeyStore struct {
	list        []types.KeyInfo
	minted      types.KeyInfo
	mintName    string
	mintPrio    types.Priority
	mintErr     error
	revokedWith string
	revokeErr   error
}

func (f *fakeKeyStore) Lookup(rawKey string) (types.KeyInfo, bool) { return types.KeyInfo{}, false }
func (f *fakeKeyStore) AnonymousPriority() types.Priority          { return 0 }
func (f *fakeKeyStore) List() []types.KeyInfo                      { return f.list }
func (f *fakeKeyStore) Mint(name string, priority types.Priority) (types.KeyInfo, error) {
	f.mintName = name
	f.mintPrio = priority
	if f.mintErr != nil {
		return types.KeyInfo{}, f.mintErr
	}
	f.minted = types.KeyInfo{Name: name, Priority: priority, Key: "secret-xyz", Created: time.Now()}
	return f.minted, nil
}
func (f *fakeKeyStore) Revoke(nameOrKey string) error {
	f.revokedWith = nameOrKey
	return f.revokeErr
}

func newTestHandler(sched types.Scheduler, ks types.KeyStore) *Handler {
	return New(sched, ks, nil)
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
		WarmModel: "qwen",
		WarmTier:  3,
		UpdatedAt: enq,
	}
	h := newTestHandler(&fakeScheduler{snap: snap}, &fakeKeyStore{})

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
	if got.WarmModel != "qwen" || got.WarmTier != 3 {
		t.Fatalf("warm mismatch: model=%q tier=%d", got.WarmModel, got.WarmTier)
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
	h := newTestHandler(&fakeScheduler{snap: snap}, &fakeKeyStore{})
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
	h := NewObserved(&fakeScheduler{}, &fakeKeyStore{}, store, nil)

	for _, path := range []string{"/api/activity", "/api/activity/req-1"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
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
	h := newTestHandler(&fakeScheduler{history: []types.HoldRecord{{ID: "hold-1", Name: "pi", StartedAt: time.Now().Add(-time.Minute), EndedAt: time.Now()}}}, &fakeKeyStore{})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/history?window=1h", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "hold-1") {
		t.Fatalf("history response: status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestListKeysRedacted(t *testing.T) {
	ks := &fakeKeyStore{list: []types.KeyInfo{
		{Name: "pi", Priority: 5, Created: time.Now()}, // no secret (already redacted)
		{Name: "bob", Priority: 2, Created: time.Now()},
	}}
	h := newTestHandler(&fakeScheduler{}, ks)

	req := httptest.NewRequest(http.MethodGet, "/api/keys", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	if strings.Contains(body, "secret") || strings.Contains(body, "\"key\"") {
		t.Fatalf("listing leaked a secret: %s", body)
	}
	var got []types.KeyInfo
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(got) != 2 || got[0].Name != "pi" || got[0].Priority != 5 {
		t.Fatalf("keys mismatch: %+v", got)
	}
	for _, k := range got {
		if k.Key != "" {
			t.Fatalf("key %s carried a secret", k.Name)
		}
	}
}

func TestMintKey(t *testing.T) {
	ks := &fakeKeyStore{}
	h := newTestHandler(&fakeScheduler{}, ks)

	req := httptest.NewRequest(http.MethodPost, "/api/keys",
		strings.NewReader(`{"name":"newby","priority":7}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201", rec.Code)
	}
	if ks.mintName != "newby" || ks.mintPrio != 7 {
		t.Fatalf("Mint called with (%q, %d)", ks.mintName, ks.mintPrio)
	}
	var got types.KeyInfo
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got.Key != "secret-xyz" {
		t.Fatalf("mint response missing secret, got key=%q", got.Key)
	}
	if got.Name != "newby" || got.Priority != 7 {
		t.Fatalf("mint response mismatch: %+v", got)
	}
}

func TestMintKeyEmptyName(t *testing.T) {
	ks := &fakeKeyStore{}
	h := newTestHandler(&fakeScheduler{}, ks)

	req := httptest.NewRequest(http.MethodPost, "/api/keys",
		strings.NewReader(`{"name":"   ","priority":1}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
	if ks.mintName != "" {
		t.Fatalf("Mint should not have been called, got %q", ks.mintName)
	}
}

func TestRevokeKeySuccess(t *testing.T) {
	ks := &fakeKeyStore{}
	h := newTestHandler(&fakeScheduler{}, ks)

	req := httptest.NewRequest(http.MethodDelete, "/api/keys/pi", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want 204", rec.Code)
	}
	if ks.revokedWith != "pi" {
		t.Fatalf("Revoke called with %q, want pi", ks.revokedWith)
	}
}

func TestRevokeKeyNotFound(t *testing.T) {
	ks := &fakeKeyStore{revokeErr: errors.New("no key matching name or secret")}
	h := newTestHandler(&fakeScheduler{}, ks)

	req := httptest.NewRequest(http.MethodDelete, "/api/keys/ghost", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", rec.Code)
	}
}

func TestIndexHTML(t *testing.T) {
	h := newTestHandler(&fakeScheduler{}, &fakeKeyStore{})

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
	snap := types.QueueSnapshot{WarmModel: "qwen", WarmTier: 4, UpdatedAt: time.Now()}
	h := newTestHandler(&fakeScheduler{snap: snap}, &fakeKeyStore{})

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
	if got.WarmModel != "qwen" || got.WarmTier != 4 {
		t.Fatalf("stream snapshot mismatch: %+v", got)
	}
}

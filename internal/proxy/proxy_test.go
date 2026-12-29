package proxy

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	activitystore "github.com/aiguy110/gpu-turnstile/internal/activity"
	"github.com/aiguy110/gpu-turnstile/internal/jobs"
	"github.com/aiguy110/gpu-turnstile/internal/router"
	"github.com/aiguy110/gpu-turnstile/internal/router/routertest"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// ---- fakes implementing the frozen interfaces ----

type fakeTicket struct {
	granted      chan struct{}
	revoke       chan struct{}
	releaseCount int32
}

func newFakeTicket(grantedNow bool) *fakeTicket {
	t := &fakeTicket{
		granted: make(chan struct{}),
		revoke:  make(chan struct{}),
	}
	if grantedNow {
		close(t.granted)
	}
	return t
}

func (t *fakeTicket) Granted() <-chan struct{}         { return t.granted }
func (t *fakeTicket) RevokeRequested() <-chan struct{} { return t.revoke }
func (t *fakeTicket) Release()                         { atomic.AddInt32(&t.releaseCount, 1) }
func (t *fakeTicket) Heartbeat() bool                  { return false }
func (t *fakeTicket) Status() types.TicketStatus       { return types.TicketStatus{} }
func (t *fakeTicket) releases() int                    { return int(atomic.LoadInt32(&t.releaseCount)) }

type fakeScheduler struct {
	mu       sync.Mutex
	ticket   *fakeTicket
	lastSpec types.AcquireSpec
	acquired int
	estimate func(types.AcquireSpec) (time.Time, bool) // nil = now
}

func (s *fakeScheduler) Acquire(spec types.AcquireSpec) types.Ticket {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastSpec = spec
	s.acquired++
	return s.ticket
}

func (s *fakeScheduler) Snapshot() types.QueueSnapshot { return types.QueueSnapshot{} }
func (s *fakeScheduler) EstimateStart(spec types.AcquireSpec) (time.Time, bool) {
	if s.estimate != nil {
		return s.estimate(spec)
	}
	return time.Now(), true
}
func (s *fakeScheduler) History(time.Time) []types.HoldRecord { return nil }
func (s *fakeScheduler) Shutdown(ctx context.Context) error   { return nil }
func (s *fakeScheduler) spec() types.AcquireSpec {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastSpec
}

type fakeKeyStore struct {
	keys map[string]types.KeyInfo
	anon types.Priority
}

func (k *fakeKeyStore) Lookup(rawKey string) (types.KeyInfo, bool) {
	info, ok := k.keys[rawKey]
	return info, ok
}
func (k *fakeKeyStore) AnonymousPriority() types.Priority { return k.anon }
func (k *fakeKeyStore) Mint(string, types.Priority) (types.KeyInfo, error) {
	return types.KeyInfo{}, nil
}
func (k *fakeKeyStore) List() []types.KeyInfo { return nil }
func (k *fakeKeyStore) Revoke(string) error   { return nil }

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// testSpecs are the model specs a test handler serves by default.
var testSpecs = map[string]string{
	"m":            routertest.ModelSpec,
	"qwen3-27b":    routertest.ModelSpec,
	"bonsai-2-27b": routertest.ModelSpec + "  slots: 2\n  ctx_pool: 98304\n",
	"served":       routertest.ModelSpec + "  served_name: org/Served-Q4.gguf\n",
}

// newHandler builds a handler whose model jobs (specs, or testSpecs when
// nil) serve on upstream at once, or stay queued when upstream is nil.
func newHandler(t *testing.T, sched *fakeScheduler, ks types.KeyStore, upstream *httptest.Server, specs map[string]string,
	routing types.RoutingCfg, activity types.ActivityStore) (*Handler, *routertest.Jobs) {
	t.Helper()
	if specs == nil {
		specs = testSpecs
	}
	addr := ""
	if upstream != nil {
		addr = strings.TrimPrefix(upstream.URL, "http://")
	}
	f := routertest.New(routertest.WriteSpecs(t, specs), addr)
	return handlerOver(t, sched, ks, f, routing, activity), f
}

// handlerOver builds a handler over the fake job manager f.
func handlerOver(t *testing.T, sched *fakeScheduler, ks types.KeyStore, f *routertest.Jobs,
	routing types.RoutingCfg, activity types.ActivityStore) *Handler {
	t.Helper()
	rtr, err := router.New(f, f.Specs, testLogger())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rtr.Close)
	if ks == nil {
		ks = &fakeKeyStore{anon: 1}
	}
	return New(sched, ks, rtr, routing, activity, testLogger())
}

// ---- tests ----

func TestProxyForwardsIntactBodyAndParsesModel(t *testing.T) {
	var upstreamBody string
	var upstreamHits int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&upstreamHits, 1)
		b, _ := io.ReadAll(r.Body)
		upstreamBody = string(b)
		w.Header().Set("Content-Type", "application/json")
		w.Write(b) // echo the body back
	}))
	defer upstream.Close()

	ticket := newFakeTicket(true)
	sched := &fakeScheduler{ticket: ticket}
	ks := &fakeKeyStore{keys: map[string]types.KeyInfo{
		"secret": {Name: "pi", Priority: 5},
	}, anon: 1}

	h, _ := newHandler(t, sched, ks, upstream, nil, types.RoutingCfg{}, nil)

	reqBody := `{"model":"qwen3-27b","messages":[{"role":"user","content":"hi"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(reqBody))
	req.Header.Set("Authorization", "Bearer secret")
	rec := httptest.NewRecorder()

	h.ServeHTTP(rec, req)

	if got := atomic.LoadInt32(&upstreamHits); got != 1 {
		t.Fatalf("upstream hits = %d, want 1", got)
	}
	if upstreamBody != reqBody {
		t.Errorf("upstream body mismatch:\n got: %s\nwant: %s", upstreamBody, reqBody)
	}
	if rec.Body.String() != reqBody {
		t.Errorf("client body mismatch:\n got: %s\nwant: %s", rec.Body.String(), reqBody)
	}
	if spec := sched.spec(); spec.Model != types.Model("qwen3-27b") {
		t.Errorf("AcquireSpec.Model = %q, want qwen3-27b", spec.Model)
	}
	if spec := sched.spec(); spec.Name != "pi" || spec.Priority != 5 || spec.Kind != types.KindLLM {
		t.Errorf("AcquireSpec = %+v, want name=pi priority=5 kind=llm", spec)
	}
	if spec := sched.spec(); spec.ID == "" {
		t.Error("AcquireSpec.ID is empty, want a random id")
	}
	if n := ticket.releases(); n != 1 {
		t.Errorf("Release called %d times, want exactly 1", n)
	}
	if rec.Header().Get("X-Turnstile-Job") != "job-1" {
		t.Errorf("X-Turnstile-Job = %q, want job-1", rec.Header().Get("X-Turnstile-Job"))
	}
}

func TestProxyStreamsResponse(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			t.Error("upstream ResponseWriter is not a Flusher")
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		for i := 0; i < 3; i++ {
			io.WriteString(w, "data: chunk\n\n")
			flusher.Flush()
		}
	}))
	defer upstream.Close()

	ticket := newFakeTicket(true)
	sched := &fakeScheduler{ticket: ticket}
	ks := &fakeKeyStore{anon: 1}

	h, _ := newHandler(t, sched, ks, upstream, nil, types.RoutingCfg{}, nil)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if got := strings.Count(rec.Body.String(), "data: chunk"); got != 3 {
		t.Errorf("streamed chunks = %d, want 3; body=%q", got, rec.Body.String())
	}
	if n := ticket.releases(); n != 1 {
		t.Errorf("Release called %d times, want exactly 1", n)
	}
}

func TestProxyObservesStreamingTextAndGenericToolCall(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, `data: {"choices":[{"delta":{"content":"hello "}}]}`+"\n\n")
		io.WriteString(w, `data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c1","function":{"name":"lookup","arguments":"{\"q\":"}}]}}]}`+"\n\n")
		io.WriteString(w, `data: {"choices":[{"delta":{"content":"world","tool_calls":[{"index":0,"function":{"arguments":"1}"}}]}}],"usage":{"completion_tokens":2}}`+"\n\n")
		io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer upstream.Close()

	store, err := activitystore.New(types.ActivityCfg{}, testLogger())
	if err != nil {
		t.Fatal(err)
	}
	sched := &fakeScheduler{ticket: newFakeTicket(true)}
	h, _ := newHandler(t, sched, nil, upstream, nil, types.RoutingCfg{}, store)
	reqBody := `{"model":"m","messages":[{"role":"user","content":"say hi"}]}`
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(reqBody)))

	list := store.List()
	if len(list) != 1 {
		t.Fatalf("activity count = %d", len(list))
	}
	got := list[0]
	if got.Status != types.ActivityCompleted || got.Prompt != "say hi" || got.Output != "hello world" || got.OutputTokens != 2 {
		t.Fatalf("activity = %+v", got)
	}
	if len(got.ToolCalls) != 1 || got.ToolCalls[0].Name != "lookup" || got.ToolCalls[0].Arguments != `{"q":1}` {
		t.Fatalf("tool calls = %+v", got.ToolCalls)
	}
}

func TestProxyClientCancelBeforeGrant(t *testing.T) {
	var upstreamHits int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&upstreamHits, 1)
	}))
	defer upstream.Close()

	ticket := newFakeTicket(false) // never granted
	sched := &fakeScheduler{ticket: ticket}
	ks := &fakeKeyStore{anon: 1}

	h, _ := newHandler(t, sched, ks, upstream, nil, types.RoutingCfg{}, nil)

	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	req = req.WithContext(ctx)
	rec := httptest.NewRecorder()

	done := make(chan struct{})
	go func() {
		h.ServeHTTP(rec, req)
		close(done)
	}()

	// Give the handler a moment to enqueue and block on the grant.
	time.Sleep(20 * time.Millisecond)
	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("ServeHTTP did not return after client cancel")
	}

	if got := atomic.LoadInt32(&upstreamHits); got != 0 {
		t.Errorf("upstream hits = %d, want 0 (never granted)", got)
	}
	if rec.Code != http.StatusRequestTimeout {
		t.Errorf("status = %d, want 408", rec.Code)
	}
	if n := ticket.releases(); n != 1 {
		t.Errorf("Release called %d times, want exactly 1", n)
	}
}

func TestProxyUnknownKeyUsesAnonymousPriority(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	ticket := newFakeTicket(true)
	sched := &fakeScheduler{ticket: ticket}
	ks := &fakeKeyStore{anon: 2} // no keys registered

	h, _ := newHandler(t, sched, ks, upstream, nil, types.RoutingCfg{}, nil)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	req.Header.Set("Authorization", "Bearer nope")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	spec := sched.spec()
	if spec.Priority != 2 {
		t.Errorf("AcquireSpec.Priority = %d, want anonymous 2", spec.Priority)
	}
	if spec.Name != anonymousName {
		t.Errorf("AcquireSpec.Name = %q, want %q", spec.Name, anonymousName)
	}
}

func TestBearerTokenFallbackToXApiKey(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer upstream.Close()

	sched := &fakeScheduler{ticket: newFakeTicket(true)}
	ks := &fakeKeyStore{keys: map[string]types.KeyInfo{
		"xkey": {Name: "viax", Priority: 9},
	}, anon: 1}

	h, _ := newHandler(t, sched, ks, upstream, nil, types.RoutingCfg{}, nil)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	req.Header.Set("X-Api-Key", "xkey")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if spec := sched.spec(); spec.Name != "viax" || spec.Priority != 9 {
		t.Errorf("X-Api-Key not honored: spec=%+v", spec)
	}
}

// A request the proxy cannot route is answered without queueing, starting a
// model or reaching one.
func TestProxyRejectsUnroutableRequests(t *testing.T) {
	var hits int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
	}))
	defer upstream.Close()
	sched := &fakeScheduler{ticket: newFakeTicket(true)}
	h, f := newHandler(t, sched, nil, upstream, nil, types.RoutingCfg{}, nil)

	for _, c := range []struct {
		body string
		code int
		err  string
	}{
		{"this is not json", http.StatusBadRequest, ""},
		{`{"messages":[]}`, http.StatusBadRequest, ""},
		{`{"model":"nope"}`, http.StatusNotFound, "model_not_found"},
		{`{"model":"m","pad":"` + strings.Repeat("x", maxBodyBytes) + `"}`, http.StatusRequestEntityTooLarge, ""},
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(c.body)))
		var e struct {
			Error struct{ Code, Message string } `json:"error"`
		}
		_ = json.Unmarshal(rec.Body.Bytes(), &e)
		if rec.Code != c.code || e.Error.Code != c.err || e.Error.Message == "" {
			t.Errorf("%.40s: %d %s, want %d code %q", c.body, rec.Code, rec.Body, c.code, c.err)
		}
	}
	if sched.acquired != 0 || f.Submits() != 0 || atomic.LoadInt32(&hits) != 0 {
		t.Errorf("acquired %d, submitted %d, upstream hits %d; want none", sched.acquired, f.Submits(), hits)
	}
}

// A spec's served_name is what its server expects in "model".
func TestProxyRewritesServedName(t *testing.T) {
	var got map[string]any
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&got)
	}))
	defer upstream.Close()
	sched := &fakeScheduler{ticket: newFakeTicket(true)}
	h, _ := newHandler(t, sched, nil, upstream, nil, types.RoutingCfg{}, nil)
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"served","temperature":0.5}`)))
	if got["model"] != "org/Served-Q4.gguf" || got["temperature"] != 0.5 {
		t.Errorf("upstream body = %v, want served_name and the rest intact", got)
	}
	if sched.spec().Model != "served" {
		t.Errorf("AcquireSpec.Model = %q, want the spec name", sched.spec().Model)
	}
}

// Prefer: wait=<s> bounds how long a request waits for its model to serve:
// at once when the learned start time already exceeds it, else when it runs
// out. The model keeps starting either way.
func TestProxyPreferWait(t *testing.T) {
	sched := &fakeScheduler{ticket: newFakeTicket(true)}
	h, f := newHandler(t, sched, nil, nil, nil, types.RoutingCfg{}, nil)
	send := func(prefer string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
		req.Header.Set("Prefer", prefer)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	notReady := func(rec *httptest.ResponseRecorder, retry string) {
		t.Helper()
		var e struct {
			Error struct{ Code string } `json:"error"`
		}
		_ = json.Unmarshal(rec.Body.Bytes(), &e)
		if rec.Code != http.StatusServiceUnavailable || e.Error.Code != "model_not_ready" || rec.Header().Get("Retry-After") != retry {
			t.Errorf("%d %s Retry-After %q, want 503 model_not_ready Retry-After %s", rec.Code, rec.Body, rec.Header().Get("Retry-After"), retry)
		}
	}

	// No start time learned yet: it waits the full second.
	start := time.Now()
	notReady(send("respond-async, wait=1"), "1")
	if d := time.Since(start); d < time.Second {
		t.Errorf("answered after %v, want the full wait", d)
	}
	if sched.acquired != 1 || f.Submits() != 1 {
		t.Errorf("acquired %d submitted %d, want 1 and 1", sched.acquired, f.Submits())
	}

	// The model has taken 40 s to start before, so wait=5 fails at once.
	f = routertest.New(routertest.WriteSpecs(t, testSpecs), "")
	past := time.Now().Add(-time.Hour)
	f.Set(jobs.Job{ID: "past", Spec: jobs.Spec{Named: "m"}, Model: &jobs.Model{Port: "api"}, State: jobs.StateSucceeded,
		StartedAt: past, ReadyAt: past.Add(40 * time.Second)})
	h = handlerOver(t, sched, nil, f, types.RoutingCfg{}, nil)
	start = time.Now()
	notReady(send("wait=5"), "40")
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Errorf("answered after %v, want at once", d)
	}
	if f.Submits() != 1 {
		t.Errorf("submitted %d, want the model started anyway", f.Submits())
	}
}

// A model job stopped while idle before the request got its slot is started
// again; the request keeps its place and is served by the new job.
func TestProxyRestartsEvictedModel(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "ok")
	}))
	defer upstream.Close()
	ticket := newFakeTicket(false)
	sched := &fakeScheduler{ticket: ticket}
	h, f := newHandler(t, sched, nil, nil, nil, types.RoutingCfg{}, nil)

	rec := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`)))
	}()
	waitUntil(t, func() bool { return f.Submits() == 1 })
	f.SetAddr(strings.TrimPrefix(upstream.URL, "http://")) // the next job serves at once
	f.End("job-1", jobs.StateSucceeded, jobs.ReasonEvicted)
	waitUntil(t, func() bool { return f.Submits() == 2 })
	close(ticket.granted)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("request not served")
	}
	if rec.Code != http.StatusOK || rec.Body.String() != "ok" || rec.Header().Get("X-Turnstile-Job") != "job-2" {
		t.Errorf("%d %q job %q, want 200 ok from job-2", rec.Code, rec.Body, rec.Header().Get("X-Turnstile-Job"))
	}
	if sched.acquired != 1 {
		t.Errorf("acquired %d, want the one ticket kept", sched.acquired)
	}
}

// A model job that fails is reported, not restarted.
func TestProxyReportsFailedModel(t *testing.T) {
	sched := &fakeScheduler{ticket: newFakeTicket(true)}
	h, f := newHandler(t, sched, nil, nil, nil, types.RoutingCfg{}, nil)
	rec := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`)))
	}()
	waitUntil(t, func() bool { return f.Submits() == 1 })
	f.End("job-1", jobs.StateFailed, jobs.ReasonRuntime)
	<-done
	if rec.Code != http.StatusBadGateway || !strings.Contains(rec.Body.String(), "job-1") || f.Submits() != 1 {
		t.Errorf("%d %s after %d submits, want 502 naming job-1", rec.Code, rec.Body, f.Submits())
	}
}

// With retries in its spec, a model job that fails before it serves is started
// again, even when the request already had its slot.
func TestProxyRetriesFailedModel(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "ok")
	}))
	defer upstream.Close()
	sched := &fakeScheduler{ticket: newFakeTicket(true)}
	h, f := newHandler(t, sched, nil, nil, map[string]string{"m": "retries: 1" + routertest.ModelSpec}, types.RoutingCfg{}, nil)
	send := func() (*httptest.ResponseRecorder, chan struct{}) {
		rec, done := httptest.NewRecorder(), make(chan struct{})
		go func() {
			defer close(done)
			h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`)))
		}()
		return rec, done
	}
	rec, done := send()
	waitUntil(t, func() bool { return f.Submits() == 1 })
	f.End("job-1", jobs.StateFailed, jobs.ReasonRuntime)
	waitUntil(t, func() bool { return f.Submits() == 2 })
	f.End("job-2", jobs.StateFailed, jobs.ReasonRuntime)
	<-done
	if rec.Code != http.StatusBadGateway || f.Submits() != 2 {
		t.Errorf("%d after %d submits, want 502 after one retry", rec.Code, f.Submits())
	}

	rec, done = send()
	waitUntil(t, func() bool { return f.Submits() == 3 })
	f.SetAddr(strings.TrimPrefix(upstream.URL, "http://"))
	f.End("job-3", jobs.StateFailed, jobs.ReasonRuntime)
	<-done
	if rec.Code != http.StatusOK || rec.Body.String() != "ok" {
		t.Errorf("%d %q, want the second job's answer", rec.Code, rec.Body)
	}
	if n := sched.ticket.releases(); n != sched.acquired {
		t.Errorf("%d tickets acquired, %d released", sched.acquired, n)
	}
}

func waitUntil(t *testing.T, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Second); !cond(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
	}
}

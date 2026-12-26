package nodes

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"
)

// serve closes the server only after the watchers started later have stopped:
// Close waits for open streams.
func serve(t *testing.T, h http.Handler) string {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv.URL
}

// watch runs a Watcher for desk against url and returns the snapshots it gets.
func watch(t *testing.T, url string, idle time.Duration) <-chan Desired {
	t.Helper()
	got := make(chan Desired, 16)
	w := &Watcher{
		Controller: url, Name: "desk", Token: "desk-token", Log: quiet, idle: idle,
		Apply: func(d Desired) { got <- d },
		sleep: func(ctx context.Context, _ time.Duration) error { return sleepCtx(ctx, time.Millisecond) },
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); w.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	return got
}

func expect(t *testing.T, got <-chan Desired, want Desired) {
	t.Helper()
	select {
	case d := <-got:
		if !reflect.DeepEqual(d, want) {
			t.Fatalf("snapshot = %+v, want %+v", d, want)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("no snapshot, want %+v", want)
	}
}

func set(t *testing.T, h *Handler, name string, jobs ...DesiredJob) {
	t.Helper()
	if _, err := h.editDesired(name, func([]DesiredJob) []DesiredJob { return jobs }); err != nil {
		t.Fatal(err)
	}
}

func TestDesiredStream(t *testing.T) {
	h, _ := newTestHandler(t, filepath.Join(t.TempDir(), "nodes.db"))
	a, b := DesiredJob{ID: "a", Attempt: 1}, DesiredJob{ID: "b", Attempt: 2}

	got := watch(t, serve(t, h), 0)
	expect(t, got, Desired{Jobs: []DesiredJob{}})
	if n := list(t, h); !n["desk"].StreamOpen || n["laptop"].StreamOpen {
		t.Errorf("stream_open: desk %v laptop %v", n["desk"].StreamOpen, n["laptop"].StreamOpen)
	}
	if got := list(t, h)["desk"].Status; got != StatusNever {
		t.Errorf("a stream without reports made desk %q", got)
	}
	set(t, h, "desk", a, b)
	expect(t, got, Desired{Revision: 1, Jobs: []DesiredJob{a, b}})
	// Neither another node's change nor an unchanged state is sent.
	set(t, h, "laptop", a)
	set(t, h, "desk", a, b)
	set(t, h, "desk")
	expect(t, got, Desired{Revision: 2, Jobs: []DesiredJob{}})
	if _, err := h.SetJob("ghost", a); err == nil {
		t.Error("SetJob accepted an unconfigured node")
	}
}

func TestDesiredAuth(t *testing.T) {
	h, _ := newTestHandler(t, filepath.Join(t.TempDir(), "nodes.db"))
	for _, c := range []struct{ node, token string }{
		{"desk", "laptop-token"}, {"desk", ""}, {"ghost", "desk-token"},
	} {
		req := httptest.NewRequest(http.MethodGet, "/nodes/"+c.node+"/desired", nil)
		req.Header.Set("Authorization", "Bearer "+c.token)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != http.StatusUnauthorized {
			t.Errorf("node %s token %q: status %d", c.node, c.token, w.Code)
		}
	}
}

// A controller restart ends the stream without delaying shutdown; the node
// reconnects and gets the state from before the restart, not an empty one.
func TestDesiredSurvivesControllerRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nodes.db")
	var current atomic.Pointer[Handler]
	lastID := make(chan string, 16)
	url := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastID <- r.Header.Get("Last-Event-ID")
		current.Load().ServeHTTP(w, r)
	}))
	first, _ := newTestHandler(t, path)
	current.Store(first)
	job := DesiredJob{ID: "a", Attempt: 1}
	set(t, first, "desk", job)

	want := Desired{Revision: 1, Jobs: []DesiredJob{job}}
	got := watch(t, url, 0)
	expect(t, got, want)

	second, _ := newTestHandler(t, path)
	current.Store(second)
	first.Close()
	expect(t, got, want)
	if a, b := <-lastID, <-lastID; a != "" || b != "1" {
		t.Errorf("Last-Event-ID = %q then %q, want none then 1", a, b)
	}
	set(t, second, "desk")
	expect(t, got, Desired{Revision: 2, Jobs: []DesiredJob{}})
}

// A connection that goes silent without closing (sleep, roaming) is replaced;
// one that only carries keepalives is not.
func TestWatcherIdle(t *testing.T) {
	h, _ := newTestHandler(t, filepath.Join(t.TempDir(), "nodes.db"))
	h.keepalive = 20 * time.Millisecond
	var conns atomic.Int32
	url := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if conns.Add(1) == 1 {
			w.WriteHeader(http.StatusOK)
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			return
		}
		h.ServeHTTP(w, r)
	}))
	got := watch(t, url, 500*time.Millisecond)
	expect(t, got, Desired{Jobs: []DesiredJob{}})
	time.Sleep(1200 * time.Millisecond)
	if n := conns.Load(); n != 2 {
		t.Errorf("%d connections, want 2: keepalives must hold the stream open", n)
	}
}

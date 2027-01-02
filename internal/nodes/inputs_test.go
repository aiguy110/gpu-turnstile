package nodes

import (
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/blobs"
	"github.com/aiguy110/gpu-turnstile/internal/node"
)

// blobServer is a controller's blob store whose replies a test can spoil.
type blobServer struct {
	http.Handler
	mu     sync.Mutex
	ranges []string // Range header of every blob request
	spoil  func(n int, w http.ResponseWriter) bool
}

func (s *blobServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !strings.HasPrefix(r.URL.Path, "/blobs/") { // the job's log
		http.NotFound(w, r)
		return
	}
	s.mu.Lock()
	s.ranges = append(s.ranges, r.Header.Get("Range"))
	n := len(s.ranges)
	s.mu.Unlock()
	if s.spoil == nil || !s.spoil(n, w) {
		s.Handler.ServeHTTP(w, r)
	}
}

func (s *blobServer) requests() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.ranges)
}

const content = "0123456789"

// inputNode is a node beside a controller that stores content.
func inputNode(t *testing.T, f *fakeRuntime, spoil func(n int, w http.ResponseWriter) bool) (*Reconciler, *blobServer, string) {
	t.Helper()
	store, err := blobs.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	w, _ := store.Create()
	io.WriteString(w, content)
	digest, err := w.Commit("")
	if err != nil {
		t.Fatal(err)
	}
	w.Close()
	isNode := func(tok, _ string) bool { return tok == "desk-token" }
	srv := &blobServer{Handler: blobs.NewHandler(store, func(string) bool { return false }, isNode, quiet), spoil: spoil}

	own, err := blobs.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	r, err := NewReconciler(ReconcilerConfig{Node: "desk", Exec: f, Dir: t.TempDir(), Blobs: own, Log: quiet,
		Results: &Results{Controller: serve(t, srv), Name: "desk", Token: "desk-token"}})
	if err != nil {
		t.Fatal(err)
	}
	r.retry = 5 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); r.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	return r, srv, digest
}

func withInput(id, digest string) DesiredJob {
	return DesiredJob{ID: id, Attempt: 1, Image: "img", MaxS: 600, Inputs: []JobInput{{Digest: digest, Container: "/in/data"}}}
}

// Jobs that share an input cause one transfer, and get the file read-only.
func TestInputFetchedOnce(t *testing.T) {
	f := newFakeRuntime()
	r, srv, digest := inputNode(t, f, nil)
	r.Apply(snapshot(1, withInput("a", digest), withInput("b", digest)))
	waitJobs(t, r, "both running", func(_ int64, jobs []JobStatus) bool {
		return len(jobs) == 2 && jobs[0].State == JobRunning && jobs[1].State == JobRunning
	})
	r.Apply(snapshot(2))
	waitGone(t, r)
	r.Apply(snapshot(3, withInput("c", digest)))
	waitState(t, r, JobRunning)
	if got := srv.requests(); len(got) != 1 {
		t.Errorf("requests = %q", got)
	}
	m := f.get("turnstile-node-c-1").spec.Mounts
	if len(m) != 1 || m[0] != (node.Mount{Host: r.cfg.Blobs.Path(digest), Container: "/in/data", ReadOnly: true}) {
		t.Fatalf("mounts = %+v", m)
	}
	if got, err := os.ReadFile(m[0].Host); string(got) != content {
		t.Errorf("input = %q, %v", got, err)
	}
}

// A cut transfer goes on where it stopped, also after an outage.
func TestInputResumes(t *testing.T) {
	r, srv, digest := inputNode(t, newFakeRuntime(), func(n int, w http.ResponseWriter) bool {
		switch n {
		case 1:
			w.Header().Set("Content-Length", "10")
			io.WriteString(w, content[:4])
			http.NewResponseController(w).Flush()
			panic(http.ErrAbortHandler)
		case 2:
			w.WriteHeader(http.StatusBadGateway)
			return true
		}
		return false
	})
	r.Apply(snapshot(1, withInput("a", digest)))
	waitState(t, r, JobRunning)
	if got := srv.requests(); !slices.Equal(got, []string{"", "bytes=4-", "bytes=4-"}) {
		t.Errorf("ranges = %q", got)
	}
	if got, _ := os.ReadFile(r.cfg.Blobs.Path(digest)); string(got) != content {
		t.Errorf("input = %q", got)
	}
}

func TestInputFails(t *testing.T) {
	for name, c := range map[string]struct {
		spoil  func(int, http.ResponseWriter) bool
		reason string
	}{
		"corrupt": {func(_ int, w http.ResponseWriter) bool { io.WriteString(w, "0123456780"); return true }, "does not match its digest"},
		"missing": {func(_ int, w http.ResponseWriter) bool { http.Error(w, "no such blob", 404); return true }, "no such blob"},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFakeRuntime()
			r, _, digest := inputNode(t, f, c.spoil)
			r.Apply(snapshot(1, withInput("a", digest)))
			st := waitState(t, r, JobFailed)
			if st.ReasonCode != ReasonStart || !strings.Contains(st.Reason, c.reason) || !strings.Contains(st.Reason, digest) {
				t.Errorf("status = %+v", st)
			}
			if len(f.events()) != 0 {
				t.Errorf("a container ran without its input: %v", f.events())
			}
			if _, ok := r.cfg.Blobs.Size(digest); ok {
				t.Error("a bad input was stored")
			}
			if left, _ := os.ReadDir(filepath.Join(r.cfg.Blobs.Path(digest), "../../tmp")); len(left) != 0 {
				t.Errorf("left behind: %v", left)
			}
		})
	}
}

// Stopping a job ends its transfer.
func TestInputStopped(t *testing.T) {
	hung := make(chan struct{})
	r, _, digest := inputNode(t, newFakeRuntime(), func(_ int, w http.ResponseWriter) bool {
		io.WriteString(w, content[:4])
		http.NewResponseController(w).Flush()
		close(hung)
		time.Sleep(200 * time.Millisecond)
		panic(http.ErrAbortHandler)
	})
	j := withInput("a", digest)
	r.Apply(snapshot(1, j))
	<-hung
	j.Stop = true
	r.Apply(snapshot(2, j))
	if st := waitState(t, r, JobExited); st.ReasonCode != ReasonStopped {
		t.Errorf("status = %+v", st)
	}
}

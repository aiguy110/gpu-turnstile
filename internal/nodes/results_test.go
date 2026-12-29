package nodes

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/node"
)

// A log survives losing the connection and the controller: the node sends the
// rest from where the controller's copy ends, while the job runs.
func TestLogResumes(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(t.TempDir(), "job", "log")
	files := func(name, id string, attempt int) (AttemptFiles, bool) {
		return AttemptFiles{Log: path}, name == "desk" && id == "a" && attempt == 1
	}
	first, _ := newTestHandler(t, filepath.Join(dir, "nodes.db"))
	first.SetJobFiles(files)
	var current atomic.Pointer[Handler]
	current.Store(first)
	var offsets atomic.Pointer[[]string]
	offsets.Store(&[]string{})
	url := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			next := append(*offsets.Load(), r.URL.Query().Get("offset"))
			offsets.Store(&next)
		}
		current.Load().ServeHTTP(w, r)
	}))
	res := &Results{Controller: url, Name: "desk", Token: "desk-token"}
	st := JobStatus{ID: "a", Attempt: 1}
	stored := func(want string) {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(2 * time.Millisecond) {
			got, _ := os.ReadFile(path)
			if string(got) == want {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("stored log = %q, want %q", got, want)
			}
		}
	}
	sent := make(chan error, 1)
	go func() {
		sent <- res.sendLog(context.Background(), st, func(ctx context.Context, w io.Writer) error {
			fmt.Fprint(w, "one\n")
			<-ctx.Done() // the job is silent
			return nil
		})
	}()
	stored("one\n") // before the job ends
	second, _ := newTestHandler(t, filepath.Join(dir, "nodes.db"))
	second.SetJobFiles(files)
	current.Store(second)
	first.Close()
	select {
	case err := <-sent:
		if err == nil {
			t.Error("an interrupted log counts as complete")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("stopping the controller did not end a silent log")
	}
	whole := func(_ context.Context, w io.Writer) error { _, err := io.WriteString(w, "one\ntwo\n"); return err }
	if err := res.sendLog(context.Background(), st, whole); err != nil {
		t.Fatal(err)
	}
	stored("one\ntwo\n")
	if got := *offsets.Load(); len(got) != 2 || got[0] != "0" || got[1] != "4" {
		t.Errorf("offsets = %v", got)
	}
	st.Attempt = 2
	if err := res.sendLog(context.Background(), st, whole); !errors.Is(err, errGone) {
		t.Errorf("another attempt's log: %v", err)
	}
}

func TestOutputs(t *testing.T) {
	h, _ := newTestHandler(t, filepath.Join(t.TempDir(), "nodes.db"))
	outputs := filepath.Join(t.TempDir(), "job", "artifacts")
	h.SetJobFiles(func(string, string, int) (AttemptFiles, bool) { return AttemptFiles{Outputs: outputs}, true })
	res := &Results{Controller: serve(t, h), Name: "desk", Token: "desk-token"}
	st := JobStatus{ID: "a", Attempt: 1}

	src := t.TempDir()
	os.MkdirAll(filepath.Join(src, "out", "sub"), 0o755)
	os.WriteFile(filepath.Join(src, "out", "sub", "f"), []byte("data"), 0o644)
	os.WriteFile(filepath.Join(src, "out", "secret"), nil, 0)
	os.Symlink("/etc/passwd", filepath.Join(src, "out", "link"))
	var skipped []string
	send := func(ctx context.Context) error {
		return res.send(ctx, http.MethodPut, st, "outputs", func(_ context.Context, w io.Writer) error {
			return node.WriteTar(src, w, func(p string, _ error) { skipped = append(skipped, p) })
		})
	}
	if err := send(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(filepath.Join(outputs, "out", "sub", "f")); string(got) != "data" {
		t.Errorf("output = %q, %v", got, err)
	}
	if _, err := os.Lstat(filepath.Join(outputs, "out", "link")); err == nil {
		t.Error("a symlink was sent")
	}
	if os.Getuid() != 0 && (len(skipped) != 1 || skipped[0] != "out/secret") {
		t.Errorf("skipped = %v", skipped)
	}

	// A cut transfer leaves the previous files alone and nothing behind.
	err := res.send(context.Background(), http.MethodPut, st, "outputs", func(_ context.Context, w io.Writer) error {
		var tar bytes.Buffer
		node.WriteTar(src, &tar, func(string, error) {})
		w.Write(tar.Bytes()[:600])
		return errors.New("read error")
	})
	if err == nil {
		t.Error("a cut transfer succeeded")
	}
	time.Sleep(50 * time.Millisecond)
	if left, _ := os.ReadDir(filepath.Dir(outputs)); len(left) != 1 {
		t.Errorf("left behind: %v", left)
	}
	if _, err := os.Stat(filepath.Join(outputs, "out", "sub", "f")); err != nil {
		t.Error(err)
	}

	for _, target := range []string{"POST logs?offset=0", "GET logs", "PUT outputs"} {
		method, what, _ := strings.Cut(target, " ")
		req := httptest.NewRequest(method, "/nodes/desk/jobs/a/1/"+what, nil)
		req.Header.Set("Authorization", "Bearer laptop-token")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != http.StatusUnauthorized {
			t.Errorf("%s with another node's token: status %d", target, w.Code)
		}
	}
}

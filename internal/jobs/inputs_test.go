package jobs

import (
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/blobs"
	"github.com/aiguy110/gpu-turnstile/internal/node"
)

func putBlob(t *testing.T, s *blobs.Store, content string) string {
	t.Helper()
	w, err := s.Create()
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	io.WriteString(w, content)
	d, err := w.Commit("")
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func inputJob(digest, more string) string {
	return `{"image":"i","time":{"max_s":60},"inputs":[{"src":"` + digest + `","container":"/in/data"}]` + more + `}`
}

// readInput exits 0 when the container sees "hello" in a read-only /in/data.
func readInput(s node.RunSpec, _ <-chan struct{}) int {
	for _, m := range s.Mounts {
		if b, _ := os.ReadFile(m.Host); m.Container == "/in/data" && m.ReadOnly && string(b) == "hello" {
			return 0
		}
	}
	return 1
}

func TestInputsHere(t *testing.T) {
	store, err := blobs.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	h := newHarness(t, newFakeExec(readInput), func(c *Config) { c.Blobs = store })
	digest := putBlob(t, store, "hello")
	old := time.Now().Add(-2 * blobs.Retention)
	os.Chtimes(store.Path(digest), old, old)
	h.waitState(h.submit(aliceKey, inputJob(digest, "")).ID, StateSucceeded)
	if info, _ := os.Stat(store.Path(digest)); time.Since(info.ModTime()) > time.Hour {
		t.Error("submitting did not renew the input")
	}

	absent := "sha256:" + strings.Repeat("0", 64)
	for body, want := range map[string]string{
		inputJob(absent, ""):                                            "no blob " + absent,
		inputJob("sha256:ABC", ""):                                      "64 lower-case hex digits",
		inputJob("host:/etc/passwd", ""):                                "planned for M5",
		inputJob("https://x.test/f", ""):                                "planned for M5",
		inputJob(digest, `,"outputs":[{"container":"/in/data"}]`):       "collides",
		strings.Replace(inputJob(digest, ""), "/in/data", "/in/", 1):    "path of a file",
		strings.Replace(inputJob(digest, ""), "/in/data", "/in:rw", 1):  "path of a file",
		strings.Replace(inputJob(digest, ""), "/in/data", "in/data", 1): "absolute path",
	} {
		resp, b := h.do("POST", "/jobs", aliceKey, body)
		if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(b), want) {
			t.Errorf("%s: %d %s, want %q", body, resp.StatusCode, b, want)
		}
	}
}

// An input reaches the node its job runs on, but never one too old to know
// about inputs, which would run the job without.
func TestInputsOnNode(t *testing.T) {
	c := newCluster(t, newFakeExec(runUntilStopped))
	c.occupy()
	old := &worker{exec: newFakeExec(readInput), vram: &fakeVRAM{}, dir: t.TempDir()}
	old.noInputs = true
	c.startWorker("n1", old)
	digest := putBlob(t, c.blobs, "hello")
	j := c.submit(aliceKey, inputJob(digest, ""))
	time.Sleep(1200 * time.Millisecond)
	if n := len(old.runs()); n != 0 {
		t.Fatal("an old node got a job with inputs")
	}
	w := c.worker("n2", readInput)
	if done := c.waitState(j.ID, StateSucceeded); done.Node != "n2" {
		t.Errorf("job = %+v", done)
	}
	if host := w.runs()[0].Mounts[0].Host; filepath.Dir(host) == filepath.Dir(c.blobs.Path(digest)) {
		t.Errorf("the node used the controller's file %s", host)
	}
}

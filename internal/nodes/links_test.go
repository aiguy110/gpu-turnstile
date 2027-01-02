package nodes

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/blobs"
	"github.com/aiguy110/gpu-turnstile/internal/hf"
)

func TestLinkedInput(t *testing.T) {
	const content = "a model's weights, as many as fit a test"
	sum := sha256.Sum256([]byte(content))
	digest := blobs.Prefix + hex.EncodeToString(sum[:])

	var host atomic.Pointer[http.HandlerFunc]
	files := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			t.Error("the node's token was sent to the file's host")
		}
		(*host.Load())(w, r)
	}))
	defer files.Close()

	h, _ := newTestHandler(t, filepath.Join(t.TempDir(), "nodes.db"))
	var links atomic.Int32
	h.SetLinker(func(_ context.Context, source string) (string, error) {
		if source != "hf:o/m@c/w" {
			return "", hf.ErrNotFound
		}
		return files.URL + "/" + strconv.Itoa(int(links.Add(1))), nil
	})
	api := httptest.NewServer(h)
	defer api.Close()
	in := JobInput{Digest: digest, Container: "/w", Source: "hf:o/m@c/w", Size: int64(len(content))}
	gone := JobInput{Digest: blobs.Prefix + strings.Repeat("1", 64), Source: "hf:o/m@c/gone", Size: 1}
	if _, err := h.SetJob("desk", DesiredJob{ID: "j", Inputs: []JobInput{in, gone}}); err != nil {
		t.Fatal(err)
	}
	fetch := func(in JobInput) (string, error) {
		t.Helper()
		store, err := blobs.Open(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		r := &Reconciler{retry: time.Millisecond, fetching: make(chan struct{}, 1), cfg: ReconcilerConfig{
			Blobs: store, Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
			Results: &Results{Controller: api.URL, Name: "desk", Token: "desk-token"},
		}}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := r.fetchInput(ctx, in); err != nil {
			if _, ok := store.Size(in.Digest); ok {
				t.Error("a failed input was stored")
			}
			return "", err
		}
		rc, err := http.NewFileTransport(http.Dir(filepath.Dir(store.Path(in.Digest)))).RoundTrip(httptest.NewRequest("GET", "/"+filepath.Base(store.Path(in.Digest)), nil))
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(rc.Body)
		rc.Body.Close()
		return string(b), nil
	}
	serve := func(f http.HandlerFunc) { links.Store(0); host.Store(&f) }
	rest := func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "w", time.Time{}, strings.NewReader(content))
	}
	// half cuts the connection after half of the file.
	half := func(w http.ResponseWriter) {
		w.Header().Set("Content-Length", strconv.Itoa(len(content)))
		w.Write([]byte(content[:len(content)/2]))
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	}

	// A cut transfer goes on where it was, with a new link after a refused one.
	var resumed atomic.Bool
	serve(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/1":
			half(w)
		case "/2":
			w.WriteHeader(http.StatusForbidden) // the link ran out
		default:
			resumed.Store(r.Header.Get("Range") == "bytes="+strconv.Itoa(len(content)/2)+"-")
			rest(w, r)
		}
	})
	if got, err := fetch(in); err != nil || got != content || !resumed.Load() || links.Load() != 3 {
		t.Errorf("resumed: %q %v %v %d", got, err, resumed.Load(), links.Load())
	}
	// A host that ignores Range makes it start over.
	serve(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/1" {
			half(w)
		}
		w.Write([]byte(content))
	})
	if got, err := fetch(in); err != nil || got != content {
		t.Errorf("no ranges: %q %v", got, err)
	}
	serve(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusForbidden) })
	if _, err := fetch(in); !errors.Is(err, errRefusedLink) || links.Load() != linkRefusals+1 || strings.Contains(err.Error(), files.URL) {
		t.Errorf("always refused: %v after %d links", err, links.Load())
	}
	for name, body := range map[string]string{"other content": strings.ToUpper(content), "too long": content + content} {
		serve(func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, body) })
		if _, err := fetch(in); !errors.Is(err, blobs.ErrDigestMismatch) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := fetch(gone); err == nil || !strings.Contains(err.Error(), "404") {
		t.Errorf("file gone: %v", err)
	}
	// Only what this node's jobs name is linked, and only for this node.
	for path, token := range map[string]string{
		"/nodes/desk/links/" + blobs.Prefix + strings.Repeat("2", 64): "desk-token",
		"/nodes/desk/links/" + digest:                                 "wrong",
	} {
		req, _ := http.NewRequest("GET", api.URL+path, nil)
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := api.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound && resp.StatusCode != http.StatusUnauthorized {
			t.Errorf("%s: %s", path, resp.Status)
		}
	}
}

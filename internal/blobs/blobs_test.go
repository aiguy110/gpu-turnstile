package blobs

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const helloDigest = "sha256:2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"

func open(t *testing.T, dir string) *Store {
	t.Helper()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func put(t *testing.T, s *Store, content string) string {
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

func TestStore(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir)
	w, _ := s.Create()
	io.WriteString(w, "hellO")
	if _, err := w.Commit(helloDigest); !errors.Is(err, ErrDigestMismatch) {
		t.Errorf("wrong content: %v", err)
	}
	w.Close()
	if _, ok := s.Size(helloDigest); ok {
		t.Error("wrong content was stored")
	}
	for range 2 { // storing it again is fine
		if d := put(t, s, "hello"); d != helloDigest {
			t.Errorf("digest = %s", d)
		}
	}
	info, err := os.Stat(s.Path(helloDigest))
	if err != nil || info.Mode().Perm() != 0o444 {
		t.Errorf("blob file: %v, %v", info, err)
	}
	s.Create() // cut short by a crash
	s = open(t, dir)
	if left, _ := os.ReadDir(filepath.Join(dir, "tmp")); len(left) != 0 {
		t.Errorf("left behind: %v", left)
	}
	if n, ok := s.Size(helloDigest); n != 5 || !ok {
		t.Errorf("after reopening: %d, %v", n, ok)
	}
}

func TestSweep(t *testing.T) {
	s := open(t, t.TempDir())
	old := time.Now().Add(-48 * time.Hour)
	unused, wanted, used, fresh := put(t, s, "unused"), put(t, s, "wanted"), put(t, s, "used"), put(t, s, "fresh")
	for _, d := range []string{unused, wanted, used} {
		os.Chtimes(s.Path(d), old, old)
	}
	if ok, err := s.Use(used); !ok || err != nil {
		t.Fatal(ok, err)
	}
	n, err := s.Sweep(time.Now().Add(-24*time.Hour), func(d string) bool { return d == wanted })
	if n != 1 || err != nil {
		t.Errorf("removed %d, %v", n, err)
	}
	for d, want := range map[string]bool{unused: false, wanted: true, used: true, fresh: true} {
		if _, ok := s.Size(d); ok != want {
			t.Errorf("%s stored = %v", d, ok)
		}
	}
	if ok, err := s.Use(unused); ok || err != nil {
		t.Errorf("using a deleted blob = %v, %v", ok, err)
	}
}

func TestHandler(t *testing.T) {
	dir := t.TempDir()
	is := func(want string) func(string) bool { return func(tok string) bool { return tok == want } }
	srv := httptest.NewServer(NewHandler(open(t, dir), is("key"), func(token, _ string) bool { return token == "node" }, slog.New(slog.NewTextHandler(io.Discard, nil))))
	defer srv.Close()
	do := func(method, path, token, body string, header ...string) (int, string) {
		t.Helper()
		req, _ := http.NewRequest(method, srv.URL+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		for i := 0; i < len(header); i += 2 {
			req.Header.Set(header[i], header[i+1])
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	for _, tok := range []string{"", "node", "other"} {
		if code, _ := do("POST", "/blobs", tok, "hello"); code != http.StatusUnauthorized {
			t.Errorf("upload with token %q: %d", tok, code)
		}
	}
	code, b := do("POST", "/blobs", "key", "hello")
	var got struct {
		Digest string
		Size   int64
	}
	json.Unmarshal([]byte(b), &got)
	if code != http.StatusCreated || got.Digest != helloDigest || got.Size != 5 {
		t.Errorf("upload = %d %s", code, b)
	}
	path := "/blobs/sha256/" + strings.TrimPrefix(helloDigest, Prefix)
	for _, tok := range []string{"key", "node"} {
		if code, b := do("GET", path, tok, ""); code != http.StatusOK || b != "hello" {
			t.Errorf("read with %s = %d %q", tok, code, b)
		}
	}
	if code, b := do("GET", path, "node", "", "Range", "bytes=3-"); code != http.StatusPartialContent || b != "lo" {
		t.Errorf("range = %d %q", code, b)
	}
	for _, c := range []struct {
		path, token string
		code        int
	}{
		{path, "", http.StatusUnauthorized},
		{path[:len(path)-1] + "0", "key", http.StatusNotFound},
		{"/blobs/sha256/..%2Ftmp", "key", http.StatusBadRequest},
	} {
		if code, _ := do("HEAD", c.path, c.token, ""); code != c.code {
			t.Errorf("HEAD %s with %q = %d, want %d", c.path, c.token, code, c.code)
		}
	}

	// An upload cut short stores nothing.
	conn, err := net.Dial("tcp", strings.TrimPrefix(srv.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	io.WriteString(conn, "POST /blobs HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer key\r\nContent-Length: 100\r\n\r\npart")
	conn.(*net.TCPConn).CloseWrite()
	if reply, _ := io.ReadAll(conn); !strings.HasPrefix(string(reply), "HTTP/1.1 400") {
		t.Errorf("cut upload: %q", reply)
	}
	conn.Close()
	for sub, want := range map[string]int{"sha256": 1, "tmp": 0} {
		if files, _ := os.ReadDir(filepath.Join(dir, sub)); len(files) != want {
			t.Errorf("%s has %d files, want %d", sub, len(files), want)
		}
	}
}

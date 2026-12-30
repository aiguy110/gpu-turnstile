package loopback

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/portfwd"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

const (
	remoteAddr = "127.0.0.1:1" // where the port is on the controller
	jobFormat  = `{"id":"j1","state":%q,"new_field":{"b":1,"a":12345678901234567890},"endpoints":{"api":"` + remoteAddr + `"}}`
)

// controller is a turnstile controller with the service job j1, whose port api
// answers a whole request with its upper-case form.
type controller struct {
	*httptest.Server
	state atomic.Value  // of j1; "" makes the controller answer 503
	auth  atomic.Value  // Authorization of the last API request
	end   chan struct{} // ends the event stream
}

func newController(t *testing.T) *controller {
	backend, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { backend.Close() })
	go func() {
		for {
			conn, err := backend.Accept()
			if err != nil {
				return
			}
			go func() {
				b, _ := io.ReadAll(conn) // needs the client's half-close
				io.WriteString(conn, strings.ToUpper(string(b)))
				conn.Close()
			}()
		}
	}()
	c := &controller{end: make(chan struct{})}
	c.state.Store("running")
	mux := http.NewServeMux()
	mux.HandleFunc("GET /jobs/j1", func(w http.ResponseWriter, r *http.Request) {
		if c.state.Load() == "" {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintf(w, jobFormat, c.state.Load())
	})
	mux.HandleFunc("GET /jobs", func(w http.ResponseWriter, r *http.Request) {
		c.auth.Store(r.Header.Get("Authorization"))
		fmt.Fprintf(w, `[{"id":"j0"},`+jobFormat+`]`, "running")
	})
	mux.HandleFunc("POST /jobs", func(w http.ResponseWriter, r *http.Request) { fmt.Fprintf(w, jobFormat, "running") })
	mux.HandleFunc("GET /jobs/images", func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, `[ {"z":1, "a":2} ]`) })
	mux.HandleFunc("GET /jobs/j1/events", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for _, msg := range []string{"started on 127.0.0.1:1", "ready: api=" + remoteAddr + " (2.0s after start)"} {
			fmt.Fprintf(w, "id: 7\nevent: running\ndata: {\"seq\":7,\"job_id\":\"j1\",\"message\":%q}\n\n", msg)
		}
		w.(http.Flusher).Flush()
		select {
		case <-c.end:
		case <-r.Context().Done():
		}
	})
	mux.HandleFunc("GET /jobs/j1/ports/api", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer node-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		up, err := net.Dial("tcp", backend.Addr().String())
		if err != nil {
			t.Error(err)
			return
		}
		defer up.Close()
		conn, _, _ := http.NewResponseController(w).Hijack()
		defer conn.Close()
		io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: turnstile-tcp\r\n\r\n")
		portfwd.Join(conn, up)
	})
	c.Server = httptest.NewServer(mux)
	t.Cleanup(c.Close)
	return c
}

// start runs a node's access to c and returns its URL and how to stop it.
func start(t *testing.T, c *controller, state string) (string, func()) {
	t.Helper()
	s, err := New(c.URL, "node-token", state, nil, quiet)
	if err != nil {
		t.Fatal(err)
	}
	s.interval = 20 * time.Millisecond
	ln, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); s.Run(ctx, ln) }()
	stop := func() { cancel(); <-done }
	t.Cleanup(stop)
	return "http://" + ln.Addr().String(), stop
}

func get(t *testing.T, url string) string {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func endpoint(t *testing.T, raw string) string {
	t.Helper()
	var j struct{ Endpoints map[string]string }
	if err := json.Unmarshal([]byte(raw), &j); err != nil {
		t.Fatalf("%v in %s", err, raw)
	}
	return j.Endpoints["api"]
}

// Every way to learn a job's endpoint gives the same address, on this machine,
// and it leads to the job.
func TestEndpoints(t *testing.T) {
	c := newController(t)
	url, _ := start(t, c, filepath.Join(t.TempDir(), "ports.json"))
	job := get(t, url+"/jobs/j1")
	addr := endpoint(t, job)
	if addr == remoteAddr || !strings.HasPrefix(addr, "127.0.0.1:") {
		t.Fatalf("endpoint = %q", addr)
	}
	if !strings.Contains(job, `"new_field":{"b":1,"a":12345678901234567890}`) {
		t.Errorf("job lost a field: %s", job)
	}
	if list := get(t, url+"/jobs"); strings.Contains(list, remoteAddr+`"`) || !strings.Contains(list, addr) || !strings.HasPrefix(list, `[{"id":"j0"}`) {
		t.Errorf("list = %s", list)
	}
	resp, err := http.Post(url+"/jobs", "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if got := endpoint(t, string(b)); got != addr {
		t.Errorf("submit = %q", got)
	}
	if got := get(t, url+"/jobs/images"); got != `[ {"z":1, "a":2} ]` {
		t.Errorf("other reply changed: %s", got)
	}

	// Events arrive while the stream is open.
	resp, err = http.Get(url + "/jobs/j1/events")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var data []string
	lines := bufio.NewScanner(resp.Body)
	for len(data) < 2 && lines.Scan() {
		if d, ok := strings.CutPrefix(lines.Text(), "data: "); ok {
			data = append(data, d)
		}
	}
	if len(data) != 2 || !strings.Contains(data[0], "started on 127.0.0.1:1") || !strings.Contains(data[1], `"ready: api=`+addr+` (2.0s after start)"`) {
		t.Errorf("events = %q", data)
	}
	close(c.end)
	if lines.Scan(); lines.Scan() {
		t.Errorf("after the stream's end: %q", lines.Text())
	}

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	io.WriteString(conn, "hello")
	conn.(*net.TCPConn).CloseWrite()
	if got, err := io.ReadAll(conn); string(got) != "HELLO" || err != nil {
		t.Errorf("through the port: %q, %v", got, err)
	}
}

// The port keeps its address while the agent restarts and while the controller
// is away, and closes when the job has ended.
func TestPortLifetime(t *testing.T) {
	c := newController(t)
	state := filepath.Join(t.TempDir(), "loopback", "ports.json")
	url, stop := start(t, c, state)
	addr := endpoint(t, get(t, url+"/jobs/j1"))
	open := func() bool {
		conn, err := net.Dial("tcp", addr)
		if err == nil {
			conn.Close()
		}
		return err == nil
	}
	stop()
	if open() {
		t.Error("open after the agent stopped")
	}
	c.state.Store("")
	url, stop = start(t, c, state)
	time.Sleep(100 * time.Millisecond)
	if !open() {
		t.Error("closed while the controller was away")
	}
	c.state.Store("running")
	if got := endpoint(t, get(t, url+"/jobs/j1")); got != addr {
		t.Errorf("after a restart: %s, want %s", got, addr)
	}
	c.state.Store("succeeded")
	for deadline := time.Now().Add(5 * time.Second); open(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("still open after the job ended")
		}
	}
	stop()
	s, err := New(c.URL, "node-token", state, nil, quiet)
	if err != nil {
		t.Fatal(err)
	}
	if len(s.ports) != 0 {
		t.Errorf("remembered %v", s.ports)
	}
}

// Requests carry the client's credentials, never the node's.
func TestCredentials(t *testing.T) {
	c := newController(t)
	url, _ := start(t, c, filepath.Join(t.TempDir(), "ports.json"))
	get(t, url+"/jobs")
	if got := c.auth.Load(); got != "" {
		t.Errorf("anonymous request arrived with %q", got)
	}
	req, _ := http.NewRequest("GET", url+"/jobs", nil)
	req.Header.Set("Authorization", "Bearer key")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if got := c.auth.Load(); got != "Bearer key" {
		t.Errorf("Authorization = %q", got)
	}
}

func TestControllerDown(t *testing.T) {
	c := newController(t)
	url, _ := start(t, c, filepath.Join(t.TempDir(), "ports.json"))
	c.Close()
	for path, want := range map[string]string{"/jobs": `{"error":"turnstile node`, "/v1/models": `{"error":{"message":"turnstile node`} {
		resp, err := http.Get(url + path)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadGateway || !strings.HasPrefix(string(b), want) {
			t.Errorf("%s = %d %s", path, resp.StatusCode, b)
		}
	}
}

func TestListenOnlyOnLoopback(t *testing.T) {
	for _, addr := range []string{":0", "0.0.0.0:0", "[::]:0", "192.168.1.5:0", "example.com:0", "8080"} {
		if ln, err := Listen(addr); err == nil {
			ln.Close()
			t.Errorf("listened on %q", addr)
		}
	}
	ln, err := Listen("localhost:0")
	if err != nil {
		t.Fatal(err)
	}
	ln.Close()
}

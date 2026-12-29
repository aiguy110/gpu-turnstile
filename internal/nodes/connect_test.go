package nodes

import (
	"context"
	"io"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/portfwd"
)

// A connection asked for while the node's stream is down, or lost with it, is
// opened once the node is back.
func TestConnectionSurvivesStreamLoss(t *testing.T) {
	h, _ := newTestHandler(t, filepath.Join(t.TempDir(), "nodes.db"))
	url := serve(t, h)
	type result struct {
		conn io.ReadWriteCloser
		err  error
	}
	dialed := make(chan result, 1)
	go func() {
		conn, err := h.DialPort(t.Context(), "desk", "a", 1, "api")
		dialed <- result{conn, err}
	}()
	open := func(token string, node string, id int64) (io.ReadWriteCloser, error) {
		return portfwd.OpenTunnel(t.Context(), http.DefaultTransport, url+"/nodes/"+node+"/connections/"+strconv.FormatInt(id, 10), token)
	}
	// Every stream delivers it.
	var c Connection
	for range 2 {
		got := make(chan Connection, 1)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		w := &Watcher{Controller: url, Name: "desk", Token: "desk-token", Log: quiet, Apply: func(Desired) {},
			Connect: func(_ context.Context, c Connection) { got <- c }}
		go func() { defer close(done); w.Run(ctx) }()
		select {
		case c = <-got:
		case <-time.After(5 * time.Second):
			t.Fatal("the node was not asked")
		}
		cancel()
		<-done
	}
	if c.Job != "a" || c.Attempt != 1 || c.Port != "api" {
		t.Errorf("connection = %+v", c)
	}
	if _, err := open("laptop-token", "desk", c.ID); err == nil || !strings.Contains(err.Error(), "401") {
		t.Errorf("wrong token: %v", err)
	}
	if _, err := open("laptop-token", "laptop", c.ID); err == nil || !strings.Contains(err.Error(), "410") {
		t.Errorf("another node's connection: %v", err)
	}
	conn, err := open("desk-token", "desk", c.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	r := <-dialed
	if r.err != nil {
		t.Fatal(r.err)
	}
	defer r.conn.Close()
	io.WriteString(conn, "hi")
	buf := make([]byte, 2)
	if _, err := io.ReadFull(r.conn, buf); err != nil || string(buf) != "hi" {
		t.Errorf("read %q, %v", buf, err)
	}
	if _, err := open("desk-token", "desk", c.ID); err == nil || !strings.Contains(err.Error(), "410") {
		t.Errorf("a second connection: %v", err)
	}

	// Nobody waits for one that was given up.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if _, err := h.DialPort(ctx, "desk", "a", 1, "api"); err == nil {
		t.Error("connected without a node")
	}
	if left := h.pendingAfter("desk", 0); len(left) != 0 {
		t.Errorf("still pending: %v", left)
	}
}

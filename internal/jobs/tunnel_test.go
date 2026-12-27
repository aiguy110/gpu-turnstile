package jobs

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"
)

// A node reaches a service's port through the controller, and its connection
// keeps the service from stopping as idle.
func TestPortTunnel(t *testing.T) {
	fastPortChecks(t)
	var exec *fakeExec
	exec = newFakeExec(httpService(t, &exec, 0))
	c := newCluster(t, exec)
	controller, err := url.Parse(c.srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	dial := func(token, job, port string) (io.ReadWriteCloser, error) {
		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(cancel)
		return DialPort(ctx, http.DefaultTransport, controller, token, job, port)
	}
	j := c.submit(aliceKey, `{"image":"llm","kind":"service","time":{"max_s":60,"max_idle_s":1},
		"ports":[{"name":"api","container":8080}],"ready":{"http":"/health"}}`)
	c.waitReady(j.ID)

	for _, bad := range []struct{ token, job, port, want string }{
		{"", j.ID, "api", "401"},
		{aliceKey, j.ID, "api", "401"},
		{"t1", "job-none", "api", "404"},
		{"t1", j.ID, "other", "503"},
	} {
		if conn, err := dial(bad.token, bad.job, bad.port); err == nil {
			conn.Close()
			t.Errorf("%+v: connected", bad)
		} else if !strings.Contains(err.Error(), bad.want) {
			t.Errorf("%+v: %v", bad, err)
		}
	}

	conn, err := dial("t1", j.ID, "api")
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(1500 * time.Millisecond)
	if got := c.getJob(j.ID); got.State != StateRunning {
		t.Fatalf("stopped while a node was connected: %s (%s)", got.State, got.Reason)
	}
	fmt.Fprint(conn, "GET /x HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
	if reply, err := io.ReadAll(conn); err != nil || !strings.HasSuffix(string(reply), "hello") {
		t.Errorf("reply = %q, %v", reply, err)
	}
	conn.Close()
	if done := c.waitState(j.ID, StateSucceeded); done.ReasonCode != ReasonIdle {
		t.Errorf("finished = %s %q", done.ReasonCode, done.Reason)
	}
}

package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/node"
	"github.com/aiguy110/gpu-turnstile/internal/nodes"
	"github.com/aiguy110/gpu-turnstile/internal/tunnel"
	"github.com/aiguy110/gpu-turnstile/internal/vast"
)

var quiet = slog.New(slog.DiscardHandler)

// TestRentedJob is the job of the tests below, run as a process of its own.
func TestRentedJob(t *testing.T) {
	addr := os.Getenv("RENTED_JOB_ADDR")
	if addr == "" {
		t.Skip("not a test")
	}
	fmt.Printf("secrets %q %q image %q\n", os.Getenv(inviteEnv), os.Getenv(vast.KeyEnv), os.Getenv("FROM_IMAGE"))
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	for {
		c, err := ln.Accept()
		if err != nil {
			t.Fatal(err)
		}
		go io.Copy(c, c)
	}
}

func freePort(t *testing.T) uint16 {
	t.Helper()
	udp, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer udp.Close()
	return udp.LocalAddr().(*net.UDPAddr).AddrPort().Port()
}

func irohKey(t *testing.T) tunnel.Key {
	t.Helper()
	k, err := tunnel.LoadKey(filepath.Join(t.TempDir(), "key"))
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func newRental(t *testing.T, invite tunnel.Invite) rentedLife {
	return rentedLife{
		invite: invite.String(), dataDir: t.TempDir(), life: time.Minute, lost: time.Minute, log: quiet,
		inventory: func(context.Context) ([]node.GPUInfo, error) { return []node.GPUInfo{}, nil },
	}
}

// runRental runs r until it says why the machine has to go.
func runRental(t *testing.T, r rentedLife) <-chan error {
	why := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		err, stopped := r.run(ctx)
		why <- err
		<-stopped
	}()
	t.Cleanup(func() { cancel(); <-ended })
	return why
}

func wantEnd(t *testing.T, why <-chan error, want string) {
	t.Helper()
	select {
	case err := <-why:
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("ended because of %v, want %q", err, want)
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("still running, want it to end with %q", want)
	}
}

func TestRentedMachine(t *testing.T) {
	t.Setenv(inviteEnv, "secret")
	t.Setenv(vast.KeyEnv, "secret")
	t.Setenv("FROM_IMAGE", "yes")
	reg, err := nodes.Open(filepath.Join(t.TempDir(), "nodes.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer reg.Close()
	h := nodes.NewHandler(reg, nil, 3*time.Second, quiet) // a report every second
	logs := t.TempDir()
	h.SetJobFiles(func(_, id string, _ int) (nodes.AttemptFiles, bool) {
		return nodes.AttemptFiles{Log: filepath.Join(logs, id)}, true
	})
	serverKey, port := irohKey(t), freePort(t)
	addr := netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), port)
	srv, err := tunnel.Listen(tunnel.ServerConfig{
		Key: serverKey, Port: port, Advertise: []netip.AddrPort{addr}, Handler: h.Guard(h), Node: h.NodeOfKey, Join: h.Join, Log: quiet,
	})
	if err != nil {
		t.Fatal(err)
	}
	shutdown := func() {
		h.Close()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		srv.Shutdown(ctx)
	}
	defer shutdown()

	// start rents a machine for job id and waits until the job serves there.
	start := func(id string, change func(*rentedLife)) (name, jobAddr string, why <-chan error) {
		t.Helper()
		name, err := reg.AddRented(id)
		if err != nil {
			t.Fatal(err)
		}
		token, err := reg.Invite(name, time.Now().Add(time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		r := newRental(t, tunnel.Invite{Controller: tunnel.Address{ID: serverKey.ID(), IPs: []netip.AddrPort{addr}}, Node: name, Token: token})
		if change != nil {
			change(&r)
		}
		jobPort := freePort(t)
		jobAddr = fmt.Sprintf("127.0.0.1:%d", jobPort)
		revision, err := h.SetJob(name, nodes.DesiredJob{
			ID: id, Attempt: 1, Image: "img", Command: []string{os.Args[0], "-test.run=^TestRentedJob$"},
			Env: map[string]string{"RENTED_JOB_ADDR": jobAddr}, MaxS: 600,
			Ports: []node.Port{{Name: "api", Container: int(jobPort)}}, Ready: &node.ReadyCheck{Port: "api"},
		})
		if err != nil {
			t.Fatal(err)
		}
		why = runRental(t, r)
		for end := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
			st, err := h.Job(name, id, 1, revision)
			if err == nil && !st.ReadyAt.IsZero() {
				return name, jobAddr, why
			}
			if time.Now().After(end) {
				t.Fatalf("job %s not ready: %+v %v", id, st, err)
			}
		}
	}
	killed := func(jobAddr string) {
		t.Helper()
		for end := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
			c, err := net.Dial("tcp", jobAddr)
			if err != nil {
				return
			}
			c.Close()
			if time.Now().After(end) {
				t.Fatal("the job still runs")
			}
		}
	}

	name, jobAddr, why := start("job-1", nil)
	conn, err := h.DialPort(t.Context(), name, "job-1", 1, "api")
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprintln(conn, "hello")
	if line, err := bufio.NewReader(conn).ReadString('\n'); line != "hello\n" {
		t.Errorf("job port answered %q, %v", line, err)
	}
	conn.Close()
	const want = `secrets "" "" image "yes"`
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		raw, _ := os.ReadFile(filepath.Join(logs, "job-1"))
		if strings.Contains(string(raw), want) {
			break
		}
		if time.Now().After(end) {
			t.Fatalf("job log = %q, want %q", raw, want)
		}
	}
	if err := h.RemoveRented(name); err != nil {
		t.Fatal(err)
	}
	wantEnd(t, why, nodes.ErrUnauthorized.Error())
	killed(jobAddr)

	// Lost contact: put off by reports, so it comes only once they fail.
	_, jobAddr, why = start("job-2", func(r *rentedLife) { r.lost = 3 * time.Second })
	select {
	case err := <-why:
		t.Fatalf("ended while in contact: %v", err)
	case <-time.After(4 * time.Second):
	}
	shutdown()
	wantEnd(t, why, "no contact")
	killed(jobAddr)
}

func TestRentedMachineWithoutController(t *testing.T) {
	addr := netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), freePort(t))
	nowhere := tunnel.Invite{Controller: tunnel.Address{ID: irohKey(t).ID(), IPs: []netip.AddrPort{addr}}, Node: "rented-x", Token: "t"}
	t.Run("deadline", func(t *testing.T) {
		t.Parallel()
		r := newRental(t, nowhere)
		r.life = time.Second
		wantEnd(t, runRental(t, r), "time is up")
		// Also for a container that started again.
		r.life = 500 * time.Millisecond
		wantEnd(t, runRental(t, r), "time is up")
	})
	t.Run("never joined", func(t *testing.T) {
		t.Parallel()
		r := newRental(t, nowhere)
		r.lost = time.Second
		wantEnd(t, runRental(t, r), "no contact")
	})
	t.Run("bad invite", func(t *testing.T) {
		t.Parallel()
		r := newRental(t, nowhere)
		r.invite = "nonsense"
		wantEnd(t, runRental(t, r), inviteEnv)
	})
	t.Run("no deadline", func(t *testing.T) {
		t.Parallel()
		r := newRental(t, nowhere)
		r.life = 0
		wantEnd(t, runRental(t, r), "--max-life")
	})
}

func TestTimeLeft(t *testing.T) {
	path, now := filepath.Join(t.TempDir(), "d", "started"), time.Now()
	for _, tt := range []struct{ after, want time.Duration }{
		{0, time.Hour}, {20 * time.Minute, 40 * time.Minute}, {2 * time.Hour, -time.Hour},
		{-time.Hour, time.Hour}, // the clock was set back
	} {
		if got, err := timeLeft(path, time.Hour, now.Add(tt.after)); err != nil || got != tt.want {
			t.Errorf("after %s: %s left, %v; want %s", tt.after, got, err, tt.want)
		}
	}
	os.WriteFile(path, nil, 0o600)
	if _, err := timeLeft(path, time.Hour, now); err == nil {
		t.Error("a damaged file was accepted")
	}
}

// A failed request to destroy the machine is repeated.
func TestDestroyRepeats(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "DELETE" || r.URL.Path != "/instances/42/" || r.Header.Get("Authorization") != "Bearer k" {
			t.Errorf("request %s %s", r.Method, r.URL)
		}
		if calls.Add(1) == 1 {
			http.Error(w, "busy", http.StatusTooManyRequests)
			return
		}
		io.WriteString(w, `{"success": true}`)
		cancel() // the machine is gone
	}))
	defer srv.Close()
	self, err := vast.NewSelf(func(k string) string { return map[string]string{"CONTAINER_ID": "42", vast.KeyEnv: "k"}[k] })
	if err != nil {
		t.Fatal(err)
	}
	self.API = srv.URL
	destroy(ctx, self, quiet)
	if calls.Load() != 2 || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		t.Errorf("%d requests, %v", calls.Load(), ctx.Err())
	}
}

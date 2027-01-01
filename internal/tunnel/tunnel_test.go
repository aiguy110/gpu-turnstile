package tunnel

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tmc/go-iroh/iroh"
	"github.com/tmc/go-iroh/relayserver"

	"github.com/aiguy110/gpu-turnstile/internal/portfwd"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// relayOnly keeps both sides on the relay, as strict firewalls do.
var relayOnly = []iroh.Option{iroh.WithoutIPTransports(), iroh.WithoutNetReport()}

// link is a TCP proxy that delays what it forwards, to give a relay the round
// trips of a distant one.
type link struct {
	ln    net.Listener
	url   string
	delay time.Duration

	mu     sync.Mutex
	frozen map[net.Conn]bool // still open, but nothing gets through
	conns  []net.Conn
}

func newLink(t *testing.T, target string, delay time.Duration) *link {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	l := &link{ln: ln, url: "http://" + ln.Addr().String(), delay: delay, frozen: make(map[net.Conn]bool)}
	go func() {
		for {
			a, err := ln.Accept()
			if err != nil {
				return
			}
			b, err := net.Dial("tcp", target)
			if err != nil {
				a.Close()
				continue
			}
			l.mu.Lock()
			l.conns = append(l.conns, a, b)
			l.mu.Unlock()
			go l.pipe(a, b)
			go l.pipe(b, a)
		}
	}()
	t.Cleanup(func() {
		ln.Close()
		l.mu.Lock()
		defer l.mu.Unlock()
		for _, c := range l.conns {
			c.Close()
		}
	})
	return l
}

func (l *link) pipe(dst, src net.Conn) {
	type chunk struct {
		at time.Time
		b  []byte
	}
	queue := make(chan chunk, 4096)
	go func() {
		defer dst.Close()
		for c := range queue {
			time.Sleep(time.Until(c.at))
			l.mu.Lock()
			frozen := l.frozen[src]
			l.mu.Unlock()
			if !frozen {
				dst.Write(c.b)
			}
		}
	}()
	defer close(queue)
	for {
		b := make([]byte, 32<<10)
		n, err := src.Read(b)
		if n > 0 {
			queue <- chunk{time.Now().Add(l.delay), b[:n]}
		}
		if err != nil {
			return
		}
	}
}

// freeze makes the connections open now go silent, as if their machine had
// lost power.
func (l *link) freeze() {
	l.ln.Close() // the old endpoint must not reconnect and reclaim its relay registration
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, c := range l.conns {
		l.frozen[c] = true
	}
}

// members stands in for the node registry.
type members struct {
	mu     sync.Mutex
	invite string
	keys   map[string]string
}

func (m *members) node(id string) (string, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	name, ok := m.keys[id]
	return name, ok, nil
}

func (m *members) join(token, id string) (JoinReply, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.invite == "" || token != m.invite {
		return JoinReply{}, ErrBadInvite
	}
	m.invite = ""
	m.keys[id] = "desk"
	return JoinReply{Node: "desk", Token: "desk-token"}, nil
}

func (m *members) revoke() {
	m.mu.Lock()
	defer m.mu.Unlock()
	clear(m.keys)
}

func newKey(t *testing.T) Key {
	t.Helper()
	k, err := LoadKey(filepath.Join(t.TempDir(), "key"))
	if err != nil {
		t.Fatal(err)
	}
	return k
}

// testNet is a controller and a node, each on its own link to one relay.
type testNet struct {
	srvLink, nodeLink *link
	srvKey, nodeKey   Key
	members           *members
	relayAddr         string
	addr              Address // the controller's, as the node knows it
}

func newTestNet(t *testing.T) *testNet {
	t.Helper()
	rs := httptest.NewServer(relayserver.New())
	t.Cleanup(rs.Close)
	target := rs.Listener.Addr().String()
	n := &testNet{
		srvLink: newLink(t, target, 20*time.Millisecond), nodeLink: newLink(t, target, 20*time.Millisecond),
		srvKey: newKey(t), nodeKey: newKey(t),
		members: &members{keys: map[string]string{}}, relayAddr: target,
	}
	n.addr = Address{ID: n.srvKey.ID(), Relays: []string{n.nodeLink.url}}
	return n
}

func (n *testNet) known() { n.members.keys[n.nodeKey.ID()] = "desk" }

func (n *testNet) listen(t *testing.T, h http.Handler, change func(*ServerConfig)) *Server {
	t.Helper()
	cfg := ServerConfig{
		Key: n.srvKey, Relays: []string{n.srvLink.url}, RelayLimit: DefaultRelayLimit,
		Handler: h, Node: n.members.node, Join: n.members.join, Log: quiet, options: relayOnly,
	}
	if change != nil {
		change(&cfg)
	}
	s, err := Listen(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { stop(s) })
	return s
}

func stop(s *Server) {
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	s.Shutdown(ctx)
}

func (n *testNet) client(t *testing.T) *Client {
	t.Helper()
	c := NewClient(ClientConfig{Key: n.nodeKey, Controller: n.addr, Log: quiet, options: relayOnly})
	t.Cleanup(c.Close)
	return c
}

func httpClient(c *Client) *http.Client {
	return &http.Client{Transport: c.Transport(http.DefaultTransport.(*http.Transport)), Timeout: 30 * time.Second}
}

func get(hc *http.Client, path string) (int, string, error) {
	resp, err := hc.Get(BaseURL + path)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b), err
}

// eventually retries like an agent does, and reports how long it took.
func eventually(t *testing.T, hc *http.Client, path, want string, within time.Duration) {
	t.Helper()
	start := time.Now()
	for {
		_, body, err := get(hc, path)
		if err == nil && body == want {
			t.Logf("%s answered after %v", path, time.Since(start).Round(time.Millisecond))
			return
		}
		if time.Since(start) > within {
			t.Fatalf("%s = %q, %v after %v", path, body, err, within)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

var echoPath = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, r.URL.Path) })

func TestJoinOverRelay(t *testing.T) {
	t.Parallel()
	n := newTestNet(t)
	n.members.invite = "ticket"
	s := n.listen(t, echoPath, nil)
	ctx := context.Background()
	c := n.client(t)
	hc := httpClient(c)

	if _, _, err := get(hc, "/nodes/desk"); !errors.Is(err, ErrRefused) {
		t.Errorf("before joining: %v, want ErrRefused", err)
	}
	if _, err := join(ctx, c.cfg, "wrong"); !errors.Is(err, ErrRefused) {
		t.Errorf("join with a wrong token: %v, want ErrRefused", err)
	}
	reply, err := join(ctx, c.cfg, "ticket")
	if err != nil || reply != (JoinReply{Node: "desk", Token: "desk-token"}) {
		t.Fatalf("join = %+v, %v", reply, err)
	}
	for path, want := range map[string]int{
		"/nodes/desk": 200, "/nodes/desk/jobs": 200, "/blobs/1": 200,
		"/nodes/other": 401, "/nodes/other/jobs": 401, "/nodes/": 401,
	} {
		if code, body, err := get(hc, path); err != nil || code != want {
			t.Errorf("GET %s = %d %q, %v, want %d", path, code, body, err, want)
		}
	}
	if got := s.Path("desk"); got != "relay" {
		t.Errorf("path = %q, want relay", got)
	}
	if !c.Relayed() || !strings.Contains(c.SlowTransfers(), "64 KiB/s") {
		t.Errorf("client: relayed %v, slow %q", c.Relayed(), c.SlowTransfers())
	}
}

// Nodes that connect right after a start stay on the relay they find the
// controller on, so it must be on a good one at once.
func TestStartsOnNearestRelay(t *testing.T) {
	t.Parallel()
	n := newTestNet(t)
	n.known()
	first, second := newLink(t, n.relayAddr, 0), newLink(t, n.relayAddr, 0)
	if first.url > second.url { // go-iroh begins with the first by URL
		first, second = second, first
	}
	first.ln.Close() // as far away as it gets
	s := n.listen(t, echoPath, func(c *ServerConfig) { c.Relays = []string{first.url, second.url} })
	if got := s.ep.HomeRelayStatus().Current(); got == nil || strings.TrimSuffix(got.URL.String(), "/") != second.url {
		t.Errorf("home relay = %v, want %s", got, second.url)
	}
	n.addr.Relays = []string{first.url, second.url}
	eventually(t, httpClient(n.client(t)), "/now", "/now", 5*time.Second)

	stop(s)
	second.ln.Close()
	n.listen(t, echoPath, func(c *ServerConfig) { c.Relays = []string{first.url, second.url} }) // no network: starts all the same
}

func TestControllerRestart(t *testing.T) {
	t.Parallel()
	for _, crash := range []bool{false, true} {
		t.Run(map[bool]string{false: "stopped", true: "crashed"}[crash], func(t *testing.T) {
			t.Parallel()
			n := newTestNet(t)
			n.known()
			s := n.listen(t, echoPath, nil)
			hc := httpClient(n.client(t))
			eventually(t, hc, "/first", "/first", 0)
			for _, generation := range []string{"second", "third"} {
				if crash {
					n.srvLink.freeze()
					n.srvLink = newLink(t, n.relayAddr, 20*time.Millisecond)
				} else {
					stop(s)
				}
				s = n.listen(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					io.WriteString(w, generation)
				}), nil)
				eventually(t, hc, "/again", generation, 35*time.Second)
			}
		})
	}
}

func TestRevocationEndsOpenStreams(t *testing.T) {
	t.Parallel()
	n := newTestNet(t)
	n.known()
	n.listen(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "open")
		http.NewResponseController(w).Flush()
		<-r.Context().Done()
	}), nil)
	hc := httpClient(n.client(t))
	resp, err := hc.Get(BaseURL + "/nodes/desk/watch")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if _, err := io.ReadFull(resp.Body, make([]byte, 4)); err != nil {
		t.Fatal(err)
	}
	n.members.revoke()
	start := time.Now()
	_, err = io.ReadAll(resp.Body)
	if took := time.Since(start); err == nil || took > checkInterval+3*time.Second {
		t.Errorf("stream ended with %v after %v", err, took)
	}
	if _, _, err := get(hc, "/nodes/desk"); !errors.Is(err, ErrRefused) {
		t.Errorf("after revocation: %v, want ErrRefused", err)
	}
}

func TestUpgradedStreams(t *testing.T) {
	t.Parallel()
	n := newTestNet(t)
	n.known()
	n.listen(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := portfwd.AcceptTunnel(w)
		if err != nil {
			return
		}
		defer c.Close()
		b, _ := io.ReadAll(c) // until the client's CloseWrite
		c.Write([]byte("got " + string(b)))
	}), nil)
	rt := n.client(t).Transport(portfwd.TunnelTransport(10 * time.Second))
	c, err := portfwd.OpenTunnel(context.Background(), rt, BaseURL+"/nodes/desk/tunnel", "desk-token")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := io.WriteString(c, "ping"); err != nil {
		t.Fatal(err)
	}
	cw, ok := c.(interface{ CloseWrite() error })
	if !ok {
		t.Fatalf("%T cannot close one direction", c)
	}
	if err := cw.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if b, err := io.ReadAll(c); string(b) != "got ping" {
		t.Errorf("read %q, %v", b, err)
	}
}

func TestRelayLimit(t *testing.T) {
	t.Parallel()
	n := newTestNet(t)
	n.known()
	const rate, size = 32 << 10, 48 << 10
	n.listen(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		if r.Method == http.MethodGet && r.URL.Path != "/ping" {
			w.Write(make([]byte, size))
		}
	}), func(c *ServerConfig) { c.RelayLimit = rate })
	hc := httpClient(n.client(t))
	if _, _, err := get(hc, "/ping"); err != nil {
		t.Fatal(err)
	}
	down := func(path string) time.Duration {
		start := time.Now()
		if _, body, err := get(hc, path); err != nil || len(body) != size {
			t.Errorf("GET %s: %d bytes, %v", path, len(body), err)
		}
		return time.Since(start)
	}
	up := func(path string) time.Duration {
		start := time.Now()
		resp, err := hc.Post(BaseURL+path, "", strings.NewReader(strings.Repeat("x", size)))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return time.Since(start)
	}
	// All but the last chunk is waited for: 40 of 48 KiB at 32 KiB/s.
	const limited = 1200 * time.Millisecond
	if got := down("/jobs/1/artifacts.tar"); got < limited {
		t.Errorf("bulk download took %v", got)
	}
	if got := up("/nodes/desk/jobs/1/outputs"); got < limited {
		t.Errorf("bulk upload took %v", got)
	}
	if got := down("/nodes/desk/desired"); got >= limited {
		t.Errorf("other download took %v", got)
	}

	// A bulk transfer leaves room for the rest.
	done := make(chan struct{})
	go func() { defer close(done); down("/blobs/1") }()
	time.Sleep(200 * time.Millisecond)
	start := time.Now()
	if _, _, err := get(hc, "/ping"); err != nil || time.Since(start) > time.Second {
		t.Errorf("request beside a transfer took %v, %v", time.Since(start), err)
	}
	<-done
}

func TestDirectPath(t *testing.T) {
	t.Parallel()
	n := newTestNet(t)
	n.known()
	s := n.listen(t, echoPath, func(c *ServerConfig) {
		c.Relays, c.options = nil, []iroh.Option{iroh.WithoutNetReport()}
	})
	c := NewClient(ClientConfig{Key: n.nodeKey, Log: quiet, Controller: Address{
		ID: n.srvKey.ID(), IPs: []netip.AddrPort{netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), s.ep.LocalAddr().Port())},
	}, options: []iroh.Option{iroh.WithoutNetReport()}})
	t.Cleanup(c.Close)
	if code, _, err := get(httpClient(c), "/blobs/1"); err != nil || code != 200 {
		t.Fatalf("GET = %d, %v", code, err)
	}
	if got := s.Path("desk"); got != "direct" {
		t.Errorf("path = %q, want direct", got)
	}
	if c.Relayed() || c.SlowTransfers() != "" {
		t.Errorf("client: relayed %v, slow %q", c.Relayed(), c.SlowTransfers())
	}
}

// A node that starts on a relay moves to the forwarded port it offers.
func TestAdvertisedPort(t *testing.T) {
	t.Parallel()
	n := newTestNet(t)
	n.known()
	s := n.listen(t, echoPath, func(c *ServerConfig) { c.options = []iroh.Option{iroh.WithoutNetReport()} })

	probe, err := net.ListenPacket("udp", "[::]:0")
	if err != nil {
		t.Fatal(err)
	}
	port := uint16(probe.LocalAddr().(*net.UDPAddr).Port)
	probe.Close()
	lan := LocalAddrs(port)
	if len(lan) == 0 {
		t.Skip("this machine has no LAN address")
	}
	c := NewClient(ClientConfig{
		Key: n.nodeKey, Controller: n.addr, Log: quiet, Port: port,
		Advertise: lan[:1],
		options:   []iroh.Option{iroh.WithoutNetReport()},
	})
	t.Cleanup(c.Close)
	hc := httpClient(c)
	eventually(t, hc, "/a", "/a", 10*time.Second)
	for start := time.Now(); s.Path("desk") != "direct"; time.Sleep(50 * time.Millisecond) {
		if time.Since(start) > 15*time.Second {
			t.Fatalf("path = %q, want direct", s.Path("desk"))
		}
	}
	if code, _, err := get(hc, "/b"); err != nil || code != 200 {
		t.Errorf("GET = %d, %v", code, err)
	}
}

func TestInviteRoundTrip(t *testing.T) {
	want := Invite{Controller: Address{ID: newKey(t).ID(), IPs: []netip.AddrPort{netip.MustParseAddrPort("192.0.2.1:7844")}, Relays: []string{"https://relay.example./"}}, Node: "desk", Token: "ticket"}
	got, err := ParseInvite(" " + want.String() + "\n")
	if err != nil || got.String() != want.String() {
		t.Errorf("ParseInvite = %+v, %v", got, err)
	}
	s := want.String()
	for _, bad := range []string{"", "ticket", s[:len(s)-9], Invite{Controller: want.Controller}.String(), Invite{Node: "desk", Token: "t"}.String()} {
		if _, err := ParseInvite(bad); err == nil {
			t.Errorf("ParseInvite(%q) succeeded", bad)
		}
	}
}

func TestLoadKeyKeepsKey(t *testing.T) {
	path := filepath.Join(t.TempDir(), "iroh", "key")
	a, err := LoadKey(path)
	if err != nil {
		t.Fatal(err)
	}
	b, err := LoadKey(path)
	if err != nil || a.ID() != b.ID() {
		t.Errorf("second load: %v, same key: %v", err, a.ID() == b.ID())
	}
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := fi.Mode().Perm(); got != 0o600 {
		t.Errorf("key file mode = %v, want 0600", got)
	}
	if err := os.WriteFile(path, []byte("damaged"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadKey(path); err == nil || strings.Contains(err.Error(), "damaged") {
		t.Errorf("damaged key file: %v", err)
	}
}

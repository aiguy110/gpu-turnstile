package jobs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
)

// Readiness and idleness polling. Variables so tests can shorten them.
var (
	readyInterval = 500 * time.Millisecond
	idleInterval  = 250 * time.Millisecond
)

// ports runs one attempt's published ports: it waits until the job is ready,
// then forwards each port from a turnstile-owned loopback listener to the
// runtime's published address, watching the traffic for time.max_idle_s.
type ports struct {
	m   *Manager
	job Job

	ctx  context.Context
	stop context.CancelFunc
	wg   sync.WaitGroup

	// ready delivers the endpoints once, or the error that ends the attempt.
	ready chan portsReady
	// idle is closed when the job has been idle for time.max_idle_s.
	idle chan struct{}

	mu   sync.Mutex
	fwds []*forwarder
}

type portsReady struct {
	endpoints map[string]string
	err       error
}

// startPorts begins readiness checks for j's running container. j.Endpoints
// from before a controller restart are rebound when their ports are free, so
// clients keep their addresses.
func (m *Manager) startPorts(j Job) *ports {
	ctx, stop := context.WithCancel(m.ctx)
	p := &ports{m: m, job: j, ctx: ctx, stop: stop, ready: make(chan portsReady, 1), idle: make(chan struct{})}
	p.wg.Add(1)
	go p.run()
	return p
}

// close stops the checks and closes every listener and forwarded connection.
func (p *ports) close() {
	p.stop()
	p.mu.Lock()
	fwds := p.fwds
	p.fwds = nil
	p.mu.Unlock()
	for _, f := range fwds {
		f.close()
	}
	p.wg.Wait()
}

func (p *ports) run() {
	defer p.wg.Done()
	backends := make(map[string]string, len(p.job.Spec.Ports))
	for _, port := range p.job.Spec.Ports {
		addr, err := p.m.exec.HostPort(p.ctx, containerName(p.job.ID), port.Container)
		if err != nil {
			if p.ctx.Err() == nil {
				p.ready <- portsReady{err: fmt.Errorf("find published port %s (%d): %w", port.Name, port.Container, err)}
			}
			return
		}
		backends[port.Name] = addr
	}
	if r := p.job.Spec.Ready; r != nil {
		tick := time.NewTicker(readyInterval)
		defer tick.Stop()
		for !probe(p.ctx, backends[r.Port], r) {
			select {
			case <-tick.C:
			case <-p.ctx.Done():
				return
			}
		}
	}
	endpoints := make(map[string]string, len(backends))
	p.mu.Lock()
	// close cancels before it takes p.fwds under the lock, so checking here
	// means every forwarder bound is one close will see.
	if p.ctx.Err() != nil {
		p.mu.Unlock()
		return
	}
	for _, port := range p.job.Spec.Ports {
		f, err := listen(p.job.Endpoints[port.Name], backends[port.Name])
		if err != nil {
			p.mu.Unlock()
			p.ready <- portsReady{err: fmt.Errorf("listen for port %s: %w", port.Name, err)}
			return
		}
		p.fwds = append(p.fwds, f)
		endpoints[port.Name] = f.ln.Addr().String()
	}
	fwds := p.fwds
	p.mu.Unlock()
	p.ready <- portsReady{endpoints: endpoints}

	maxIdle := time.Duration(p.job.Spec.Time.MaxIdleS) * time.Second
	if maxIdle <= 0 {
		return
	}
	tick := time.NewTicker(idleInterval)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
		case <-p.ctx.Done():
			return
		}
		idle := true
		for _, f := range fwds {
			if f.idleFor() < maxIdle {
				idle = false
				break
			}
		}
		if idle {
			close(p.idle)
			return
		}
	}
}

// probe runs one ready check against a published address.
func probe(ctx context.Context, addr string, r *Ready) bool {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if r.HTTP != "" {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+r.HTTP, nil)
		if err != nil {
			return false
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return false
		}
		io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		resp.Body.Close()
		return resp.StatusCode >= 200 && resp.StatusCode < 300
	}
	// Rootless runtimes accept on the host side even when nothing listens in
	// the container, then reset the connection; a container that listens
	// keeps it open (or speaks first).
	var d net.Dialer
	c, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return false
	}
	defer c.Close()
	c.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	n, err := c.Read(make([]byte, 1))
	return n > 0 || errors.Is(err, os.ErrDeadlineExceeded)
}

// forwarder accepts on a loopback listener and copies each connection to the
// backend, tracking open connections for idleness.
type forwarder struct {
	ln      net.Listener
	backend string

	mu     sync.Mutex
	conns  map[net.Conn]bool
	active int       // client connections open
	last   time.Time // when the last one closed (or the forwarder started)
	closed bool
	wg     sync.WaitGroup
}

// listen binds prefer (a previous endpoint) when it is free, else any
// loopback port.
func listen(prefer, backend string) (*forwarder, error) {
	var ln net.Listener
	var err error
	if prefer != "" {
		ln, err = net.Listen("tcp", prefer)
	}
	if prefer == "" || err != nil {
		if ln, err = net.Listen("tcp", "127.0.0.1:0"); err != nil {
			return nil, err
		}
	}
	f := &forwarder{ln: ln, backend: backend, conns: make(map[net.Conn]bool), last: time.Now()}
	f.wg.Add(1)
	go f.serve()
	return f, nil
}

func (f *forwarder) serve() {
	defer f.wg.Done()
	for {
		c, err := f.ln.Accept()
		if err != nil {
			return
		}
		if !f.track(c, true) {
			c.Close()
			return
		}
		f.wg.Add(1)
		go f.handle(c)
	}
}

// track registers c; client connections count as activity. It reports false
// once the forwarder is closed.
func (f *forwarder) track(c net.Conn, client bool) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return false
	}
	f.conns[c] = true
	if client {
		f.active++
	}
	return true
}

func (f *forwarder) untrack(c net.Conn, client bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.conns, c)
	if client {
		f.active--
		f.last = time.Now()
	}
}

func (f *forwarder) handle(client net.Conn) {
	defer f.wg.Done()
	defer f.untrack(client, true)
	defer client.Close()
	backend, err := net.DialTimeout("tcp", f.backend, 5*time.Second)
	if err != nil {
		return
	}
	defer backend.Close()
	if !f.track(backend, false) {
		return
	}
	defer f.untrack(backend, false)
	done := make(chan struct{})
	go func() {
		pipe(backend, client)
		close(done)
	}()
	pipe(client, backend)
	<-done
}

// pipe copies src to dst, then half-closes dst so the peer sees EOF while
// the other direction finishes.
func pipe(dst, src net.Conn) {
	io.Copy(dst, src)
	if tc, ok := dst.(*net.TCPConn); ok {
		tc.CloseWrite()
	} else {
		dst.Close()
	}
}

// idleFor is how long no client connection has been open.
func (f *forwarder) idleFor() time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.active > 0 {
		return 0
	}
	return time.Since(f.last)
}

func (f *forwarder) close() {
	f.mu.Lock()
	f.closed = true
	for c := range f.conns {
		c.Close()
	}
	f.mu.Unlock()
	f.ln.Close()
	f.wg.Wait()
}

// formatEndpoints renders endpoints as "name=addr, ..." for events.
func formatEndpoints(eps map[string]string) string {
	names := make([]string, 0, len(eps))
	for n := range eps {
		names = append(names, n)
	}
	sort.Strings(names)
	parts := make([]string, len(names))
	for i, n := range names {
		parts[i] = n + "=" + eps[n]
	}
	return strings.Join(parts, ", ")
}

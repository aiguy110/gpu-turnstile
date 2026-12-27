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

	"github.com/aiguy110/gpu-turnstile/internal/portfwd"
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
	fwds []*portfwd.Forwarder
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
		f.Close()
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
		backend := backends[port.Name]
		f, err := portfwd.Listen(p.job.Endpoints[port.Name], func(ctx context.Context) (io.ReadWriteCloser, error) {
			return dialTCP(ctx, backend)
		})
		if err != nil {
			p.mu.Unlock()
			p.ready <- portsReady{err: fmt.Errorf("listen for port %s: %w", port.Name, err)}
			return
		}
		p.fwds = append(p.fwds, f)
		endpoints[port.Name] = f.Addr()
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
			if f.IdleFor() < maxIdle {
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

// readyPrefix starts the event message that announces a job's endpoints.
const readyPrefix = "ready: "

// MapReadyMessage replaces every address in the event message that announces a
// job's endpoints by addr(port name). Other messages come back as they are.
func MapReadyMessage(msg string, addr func(name string) (string, error)) (string, error) {
	list, ok := strings.CutPrefix(msg, readyPrefix)
	if !ok {
		return msg, nil
	}
	list, note, noted := strings.Cut(list, " (")
	eps := make(map[string]string)
	for part := range strings.SplitSeq(list, ", ") {
		name, _, ok := strings.Cut(part, "=")
		if !ok {
			return msg, nil
		}
		var err error
		if eps[name], err = addr(name); err != nil {
			return "", err
		}
	}
	msg = readyPrefix + formatEndpoints(eps)
	if noted {
		msg += " (" + note
	}
	return msg, nil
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

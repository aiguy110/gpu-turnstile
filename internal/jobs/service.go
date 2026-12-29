package jobs

import (
	"context"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/node"
	"github.com/aiguy110/gpu-turnstile/internal/portfwd"
)

// Readiness and idleness polling. Variables so tests can shorten them.
var (
	readyInterval = node.ReadyInterval
	idleInterval  = 250 * time.Millisecond
)

// ports runs one attempt's published ports: it waits until the job is ready,
// then forwards each port from a turnstile-owned loopback listener to the
// container, watching the traffic for time.max_idle_s.
type ports struct {
	job  Job
	open openPorts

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

// openPorts waits until a job is ready and returns how to connect to each of
// its ports.
type openPorts func(ctx context.Context) (map[string]portfwd.Dial, error)

type portsReady struct {
	endpoints map[string]string
	err       error
}

// startPorts forwards the ports of j's running container once open returns.
// The endpoints j had before a controller restart or in its previous attempt
// are rebound when their ports are free, so clients keep their addresses.
func (m *Manager) startPorts(j Job, open openPorts) *ports {
	ctx, stop := context.WithCancel(m.ctx)
	p := &ports{job: j, open: open, ctx: ctx, stop: stop, ready: make(chan portsReady, 1), idle: make(chan struct{})}
	p.wg.Add(1)
	go p.run()
	return p
}

// localPorts opens the ports of j's container on this machine.
func (m *Manager) localPorts(j Job) openPorts {
	return func(ctx context.Context) (map[string]portfwd.Dial, error) {
		addrs, err := node.PortAddrs(ctx, m.exec, containerName(j.ID), j.Spec.nodePorts())
		if err != nil {
			return nil, err
		}
		if c := j.Spec.readyCheck(); c != nil {
			if err := c.Wait(ctx, addrs[c.Port], readyInterval); err != nil {
				return nil, err
			}
		}
		dials := make(map[string]portfwd.Dial, len(addrs))
		for name, addr := range addrs {
			dials[name] = func(ctx context.Context) (io.ReadWriteCloser, error) { return portfwd.DialTCP(ctx, addr) }
		}
		return dials, nil
	}
}

// remotePorts opens the ports of j's container on its node, which has found it
// ready.
func (m *Manager) remotePorts(j Job) openPorts {
	return func(context.Context) (map[string]portfwd.Dial, error) {
		dials := make(map[string]portfwd.Dial, len(j.Spec.Ports))
		for _, p := range j.Spec.Ports {
			dials[p.Name] = func(ctx context.Context) (io.ReadWriteCloser, error) {
				conn, err := m.cfg.Nodes.DialPort(ctx, j.Node, j.ID, j.Attempt, p.Name)
				if err != nil && ctx.Err() == nil {
					m.log.Warn("connect to job port", "err", err)
				}
				return conn, err
			}
		}
		return dials, nil
	}
}

// ready records and announces that j serves on endpoints.
func (m *Manager) ready(j *Job, endpoints map[string]string) {
	msg := readyPrefix + formatEndpoints(endpoints)
	if j.ReadyAt.IsZero() {
		j.ReadyAt = time.Now().UTC()
		msg += fmt.Sprintf(" (%.1fs after start)", j.ReadyAt.Sub(j.StartedAt).Seconds())
	} else {
		msg += " (adopted after a restart)"
	}
	j.Endpoints, j.lastEndpoints = endpoints, endpoints
	m.event(j, msg)
}

// idleEnd is the end of a service stopped for want of traffic.
func idleEnd(j Job) attemptEnd {
	return attemptEnd{state: StateSucceeded, code: ReasonIdle,
		reason: fmt.Sprintf("stopped after %ds without traffic (time.max_idle_s)", j.Spec.Time.MaxIdleS)}
}

func (s Spec) nodePorts() []node.Port {
	var out []node.Port
	for _, p := range s.Ports {
		out = append(out, node.Port{Name: p.Name, Container: p.Container})
	}
	return out
}

func (s Spec) readyCheck() *node.ReadyCheck {
	if s.Ready == nil {
		return nil
	}
	return &node.ReadyCheck{Port: s.Ready.Port, HTTP: s.Ready.HTTP}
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
	dials, err := p.open(p.ctx)
	if err != nil {
		if p.ctx.Err() == nil {
			p.ready <- portsReady{err: err}
		}
		return
	}
	previous := p.job.Endpoints
	if len(previous) == 0 {
		previous = p.job.lastEndpoints
	}
	endpoints := make(map[string]string, len(dials))
	p.mu.Lock()
	// close cancels before it takes p.fwds under the lock, so checking here
	// means every forwarder bound is one close will see.
	if p.ctx.Err() != nil {
		p.mu.Unlock()
		return
	}
	for _, port := range p.job.Spec.Ports {
		f, err := portfwd.Listen(previous[port.Name], dials[port.Name])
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

package node

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"time"
)

// ReadyInterval is the pause between two ready checks.
const ReadyInterval = 500 * time.Millisecond

// Port is a container TCP port under the name its job gives it.
type Port struct {
	Name      string `json:"name"`
	Container int    `json:"container"`
}

// ReadyCheck tells that a container serves: a GET of the path HTTP on Port is
// answered 2xx or, without HTTP, Port keeps a TCP connection open.
type ReadyCheck struct {
	Port string `json:"port"`
	HTTP string `json:"http,omitempty"`
}

// PortAddrs returns the host address of each published port of a running
// container, by name.
func PortAddrs(ctx context.Context, exec Executor, container string, ports []Port) (map[string]string, error) {
	addrs := make(map[string]string, len(ports))
	for _, p := range ports {
		addr, err := exec.HostPort(ctx, container, p.Container)
		if err != nil {
			return nil, fmt.Errorf("find published port %s (%d): %w", p.Name, p.Container, err)
		}
		addrs[p.Name] = addr
	}
	return addrs, nil
}

// Wait repeats the check against addr, the host address of c.Port, until it
// passes. It fails only when ctx is done.
func (c ReadyCheck) Wait(ctx context.Context, addr string, interval time.Duration) error {
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for !c.probe(ctx, addr) {
		select {
		case <-tick.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (c ReadyCheck) probe(ctx context.Context, addr string) bool {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if c.HTTP != "" {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+c.HTTP, nil)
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
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return false
	}
	defer conn.Close()
	conn.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	n, err := conn.Read(make([]byte, 1))
	return n > 0 || errors.Is(err, os.ErrDeadlineExceeded)
}

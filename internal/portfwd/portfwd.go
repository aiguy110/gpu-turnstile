// Package portfwd forwards loopback TCP ports to a backend: a container's
// published port on the controller's machine, a tunnel to the controller on
// every other one.
package portfwd

import (
	"context"
	"io"
	"net"
	"sync"
	"time"
)

// Dial connects to a forwarder's backend. ctx ends when the forwarder closes.
type Dial func(ctx context.Context) (io.ReadWriteCloser, error)

// Forwarder accepts on a loopback listener and copies each connection to the
// backend, tracking open connections for idleness.
type Forwarder struct {
	ln     net.Listener
	dial   Dial
	ctx    context.Context
	cancel context.CancelFunc

	mu     sync.Mutex
	conns  map[io.Closer]bool
	active int       // client connections open
	last   time.Time // when the last one closed (or the forwarder started)
	closed bool
	wg     sync.WaitGroup
}

// Listen binds prefer (a previous address) when it is free, else any loopback
// port.
func Listen(prefer string, dial Dial) (*Forwarder, error) {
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
	f := &Forwarder{ln: ln, dial: dial, conns: make(map[io.Closer]bool), last: time.Now()}
	f.ctx, f.cancel = context.WithCancel(context.Background())
	f.wg.Add(1)
	go f.serve()
	return f, nil
}

// Addr is the address clients connect to.
func (f *Forwarder) Addr() string { return f.ln.Addr().String() }

func (f *Forwarder) serve() {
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
func (f *Forwarder) track(c io.Closer, client bool) bool {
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

func (f *Forwarder) untrack(c io.Closer, client bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.conns, c)
	if client {
		f.active--
		f.last = time.Now()
	}
}

func (f *Forwarder) handle(client net.Conn) {
	defer f.wg.Done()
	defer f.untrack(client, true)
	defer client.Close()
	backend, err := f.dial(f.ctx)
	if err != nil {
		return
	}
	defer backend.Close()
	if !f.track(backend, false) {
		return
	}
	defer f.untrack(backend, false)
	Join(client, backend)
}

// Join copies between a and b until both directions have ended. It closes
// neither.
func Join(a, b io.ReadWriteCloser) {
	done := make(chan struct{})
	go func() {
		pipe(b, a)
		close(done)
	}()
	pipe(a, b)
	<-done
}

// pipe copies src to dst, then half-closes dst so the peer sees EOF while
// the other direction finishes.
func pipe(dst io.WriteCloser, src io.Reader) {
	io.Copy(dst, src)
	if cw, ok := dst.(interface{ CloseWrite() error }); !ok || cw.CloseWrite() != nil {
		dst.Close()
	}
}

// IdleFor is how long no client connection has been open.
func (f *Forwarder) IdleFor() time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.active > 0 {
		return 0
	}
	return time.Since(f.last)
}

// Close stops listening and closes every forwarded connection.
func (f *Forwarder) Close() {
	f.mu.Lock()
	f.closed = true
	for c := range f.conns {
		c.Close()
	}
	f.mu.Unlock()
	f.cancel()
	f.ln.Close()
	f.wg.Wait()
}

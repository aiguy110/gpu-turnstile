package tunnel

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

// Large transfers over a relay are kept below its capacity, by the side that
// sends them, so that reports, desired states and job ports still get through.

// DefaultRelayLimit is in bytes per second: half of what the public relays gave.
const DefaultRelayLimit = 64 << 10

// limitChunk is how much is sent at once.
const limitChunk = 8 << 10

// bulk reports whether requests to path carry files or logs.
func bulk(path string) bool {
	if path == "/blobs" || strings.HasPrefix(path, "/blobs/") {
		return true
	}
	if !strings.HasPrefix(path, "/nodes/") && !strings.HasPrefix(path, "/jobs/") {
		return false
	}
	for _, part := range []string{"/outputs", "/checkpoint", "/logs", "/artifacts", "/artifacts.tar"} {
		if strings.HasSuffix(path, part) || strings.Contains(path, part+"/") {
			return true
		}
	}
	return false
}

// limiter spreads transfers evenly over time.
type limiter struct {
	mu   sync.Mutex
	rate int64     // bytes per second
	next time.Time // when what was sent so far has gone through
}

func (l *limiter) setRate(rate int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.rate = rate
}

func (l *limiter) wait(ctx context.Context, n int) error {
	l.mu.Lock()
	now := time.Now()
	if l.next.Before(now) {
		l.next = now
	}
	delay := l.next.Sub(now)
	l.next = l.next.Add(time.Duration(n) * time.Second / time.Duration(l.rate))
	l.mu.Unlock()
	if delay == 0 {
		return ctx.Err()
	}
	t := time.NewTimer(delay)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// limitedBody is a request body, limited while relayed says so.
type limitedBody struct {
	io.ReadCloser
	ctx     context.Context
	limit   *limiter
	relayed func() bool
}

func (b *limitedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p[:min(len(p), limitChunk)])
	if n > 0 && b.relayed() {
		if werr := b.limit.wait(b.ctx, n); werr != nil {
			return 0, werr
		}
	}
	return n, err
}

// limitedResponse is the same for a response.
type limitedResponse struct {
	http.ResponseWriter
	ctx     context.Context
	limit   *limiter
	relayed func() bool
}

func (w *limitedResponse) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *limitedResponse) Write(p []byte) (n int, err error) {
	for {
		chunk := p[n:min(len(p), n+limitChunk)]
		if len(chunk) > 0 && w.relayed() {
			if err := w.limit.wait(w.ctx, len(chunk)); err != nil {
				return n, err
			}
		}
		m, err := w.ResponseWriter.Write(chunk)
		if n += m; err != nil || n == len(p) {
			return n, err
		}
	}
}

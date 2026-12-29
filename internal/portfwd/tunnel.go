package portfwd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"
)

// TunnelProtocol is what an HTTP/1.1 request upgrades to so that the
// connection carries the bytes of one TCP connection.
const TunnelProtocol = "turnstile-tcp"

// WantsTunnel reports whether r asks to become a tunnel, and answers it
// otherwise.
func WantsTunnel(w http.ResponseWriter, r *http.Request) bool {
	if strings.EqualFold(r.Header.Get("Upgrade"), TunnelProtocol) {
		return true
	}
	w.Header().Set("Upgrade", TunnelProtocol)
	http.Error(w, "this route needs Upgrade: "+TunnelProtocol, http.StatusUpgradeRequired)
	return false
}

// AcceptTunnel turns the request w answers into a tunnel. After an error the
// request needs no other answer.
func AcceptTunnel(w http.ResponseWriter) (io.ReadWriteCloser, error) {
	conn, buf, err := http.NewResponseController(w).Hijack()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return nil, err
	}
	if _, err := fmt.Fprintf(conn, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: %s\r\n\r\n", TunnelProtocol); err != nil {
		conn.Close()
		return nil, err
	}
	return hijacked{conn, buf.Reader}, nil
}

// hijacked reads what the HTTP server had buffered first.
type hijacked struct {
	net.Conn
	r io.Reader
}

func (c hijacked) Read(p []byte) (int, error) { return c.r.Read(p) }

func (c hijacked) CloseWrite() error {
	if cw, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return errors.ErrUnsupported
}

// TunnelTransport returns a transport for OpenTunnel, which gives the server
// timeout to answer. Only HTTP/1.1 can upgrade.
func TunnelTransport(timeout time.Duration) *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.Protocols = new(http.Protocols)
	t.Protocols.SetHTTP1(true)
	t.ResponseHeaderTimeout = timeout
	return t
}

// OpenTunnel requests a tunnel at url with a bearer token. Once it is open, ctx
// no longer affects it.
func OpenTunnel(ctx context.Context, rt http.RoundTripper, url, token string) (io.ReadWriteCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", TunnelProtocol)
	resp, err := rt.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		defer resp.Body.Close()
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
		return nil, fmt.Errorf("controller replied %s: %s", resp.Status, strings.TrimSpace(string(msg)))
	}
	conn, ok := resp.Body.(io.ReadWriteCloser)
	if !ok {
		resp.Body.Close()
		return nil, errors.New("the connection to the controller cannot be upgraded")
	}
	return conn, nil
}

// DialTCP connects to addr.
func DialTCP(ctx context.Context, addr string) (io.ReadWriteCloser, error) {
	d := net.Dialer{Timeout: 5 * time.Second}
	return d.DialContext(ctx, "tcp", addr)
}

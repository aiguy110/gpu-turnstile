package jobs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/portfwd"
)

// tunnelProtocol is what GET /jobs/{id}/ports/{name} upgrades to: the bytes of
// one TCP connection to the job's port.
const tunnelProtocol = "turnstile-tcp"

// dialTCP connects to addr.
func dialTCP(ctx context.Context, addr string) (io.ReadWriteCloser, error) {
	d := net.Dialer{Timeout: 5 * time.Second}
	return d.DialContext(ctx, "tcp", addr)
}

// handlePort connects a node to a port of a running job, through the job's
// endpoint so that it counts as traffic for time.max_idle_s.
func (h *Handler) handlePort(w http.ResponseWriter, r *http.Request) {
	tok, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if h.m.cfg.Nodes == nil || !h.m.cfg.Nodes.IsNodeToken(strings.TrimSpace(tok)) {
		writeError(w, http.StatusUnauthorized, "job ports are open to cluster nodes only; connect to the job's endpoints")
		return
	}
	if !strings.EqualFold(r.Header.Get("Upgrade"), tunnelProtocol) {
		w.Header().Set("Upgrade", tunnelProtocol)
		writeError(w, http.StatusUpgradeRequired, "this route needs Upgrade: "+tunnelProtocol)
		return
	}
	j, ok := h.job(w, r)
	if !ok {
		return
	}
	addr := j.Endpoints[r.PathValue("port")]
	if addr == "" {
		writeError(w, http.StatusServiceUnavailable, "the job has no such port, or is not ready")
		return
	}
	backend, err := dialTCP(r.Context(), addr)
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	defer backend.Close()
	conn, buf, err := http.NewResponseController(w).Hijack()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	defer conn.Close()
	if _, err := fmt.Fprintf(conn, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: %s\r\n\r\n", tunnelProtocol); err != nil {
		return
	}
	portfwd.Join(hijacked{conn, buf.Reader}, backend)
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

// DialPort opens a connection to a job's port through the controller, as the
// node whose token it is given.
func DialPort(ctx context.Context, rt http.RoundTripper, controller *url.URL, token, job, port string) (io.ReadWriteCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, controller.JoinPath("jobs", url.PathEscape(job), "ports", url.PathEscape(port)).String(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", tunnelProtocol)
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

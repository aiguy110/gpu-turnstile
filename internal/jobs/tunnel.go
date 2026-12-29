package jobs

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/aiguy110/gpu-turnstile/internal/portfwd"
)

// handlePort connects a node to a port of a running job, through the job's
// endpoint so that it counts as traffic for time.max_idle_s.
func (h *Handler) handlePort(w http.ResponseWriter, r *http.Request) {
	tok, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if h.m.cfg.Nodes == nil || !h.m.cfg.Nodes.IsNodeToken(strings.TrimSpace(tok)) {
		writeError(w, http.StatusUnauthorized, "job ports are open to cluster nodes only; connect to the job's endpoints")
		return
	}
	if !portfwd.WantsTunnel(w, r) {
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
	backend, err := portfwd.DialTCP(r.Context(), addr)
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	defer backend.Close()
	conn, err := portfwd.AcceptTunnel(w)
	if err != nil {
		return
	}
	defer conn.Close()
	portfwd.Join(conn, backend)
}

// DialPort opens a connection to a job's port through the controller, as the
// node whose token it is given.
func DialPort(ctx context.Context, rt http.RoundTripper, controller *url.URL, token, job, port string) (io.ReadWriteCloser, error) {
	u := controller.JoinPath("jobs", url.PathEscape(job), "ports", url.PathEscape(port))
	return portfwd.OpenTunnel(ctx, rt, u.String(), token)
}

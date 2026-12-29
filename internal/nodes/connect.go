package nodes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/node"
	"github.com/aiguy110/gpu-turnstile/internal/portfwd"
)

// The controller may be unable to reach a node, so for a connection to a job's
// port it asks for one over the node's desired-state stream (event "connect",
// a Connection), and the node opens it:
//
//	GET /nodes/{name}/connections/{id}   upgraded to portfwd.TunnelProtocol
//
// The node then joins it to the job's published port. 410 means that nobody
// waits for that connection any more.

// connectTimeout is how long a connection may take to be opened. It spans a
// short loss of the node's stream.
const connectTimeout = 10 * time.Second

// Connection asks a node for a connection to a port of one of its jobs.
type Connection struct {
	ID      int64  `json:"id"`
	Job     string `json:"job"`
	Attempt int    `json:"attempt"`
	Port    string `json:"port"`
}

// pendingConn is a Connection the node called node has yet to open.
type pendingConn struct {
	Connection
	node string
	conn chan io.ReadWriteCloser // receives once, nil on failure
}

// DialPort connects to a port of a job attempt running on the node name.
func (h *Handler) DialPort(ctx context.Context, name, job string, attempt int, port string) (io.ReadWriteCloser, error) {
	ctx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	p := &pendingConn{node: name, conn: make(chan io.ReadWriteCloser, 1)}
	h.mu.Lock()
	h.lastConn++
	id := h.lastConn
	p.Connection = Connection{ID: id, Job: job, Attempt: attempt, Port: port}
	h.pending[id] = p
	h.mu.Unlock()
	h.wake(h.streams, name)

	var conn io.ReadWriteCloser
	select {
	case conn = <-p.conn:
	case <-ctx.Done():
		if h.takePending(name, id) == nil {
			conn = <-p.conn // it is being opened right now
		}
	}
	if conn == nil {
		return nil, fmt.Errorf("node %s opened no connection to port %s of job %s", name, port, job)
	}
	return conn, nil
}

// takePending removes and returns a connection that name has yet to open, nil
// if there is none.
func (h *Handler) takePending(name string, id int64) *pendingConn {
	h.mu.Lock()
	defer h.mu.Unlock()
	p := h.pending[id]
	if p == nil || p.node != name {
		return nil
	}
	delete(h.pending, id)
	return p
}

// pendingAfter returns the connections with an ID above last that name has yet
// to open, by ID. Every stream sends all of them, because an earlier one may
// have died with the request.
func (h *Handler) pendingAfter(name string, last int64) []Connection {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []Connection
	for _, id := range slices.Sorted(maps.Keys(h.pending)) {
		if p := h.pending[id]; id > last && p.node == name {
			out = append(out, p.Connection)
		}
	}
	return out
}

func (h *Handler) handleConnection(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if !h.authorized(name, r) {
		writeError(w, http.StatusUnauthorized, "unknown node or wrong node token")
		return
	}
	if !portfwd.WantsTunnel(w, r) {
		return
	}
	id, _ := strconv.ParseInt(r.PathValue("id"), 10, 64)
	p := h.takePending(name, id)
	if p == nil {
		writeError(w, http.StatusGone, "nobody waits for this connection")
		return
	}
	conn, err := portfwd.AcceptTunnel(w)
	if err != nil {
		h.log.Warn("accept connection to job port", "node", name, "id", p.Job, "port", p.Port, "err", err)
		p.conn <- nil
		return
	}
	p.conn <- conn
}

// decodeConnection reads the data of a "connect" event.
func decodeConnection(data string) (c Connection, err error) {
	if err = json.Unmarshal([]byte(data), &c); err != nil {
		err = fmt.Errorf("decode connection request: %w", err)
	}
	return c, err
}

// ServesPorts reports whether the node can run jobs with ports.
func (r *Reconciler) ServesPorts() bool { return r.cfg.Results != nil }

// Connect opens the connection c asks for and carries it until either side or
// ctx ends it.
func (r *Reconciler) Connect(ctx context.Context, c Connection) {
	if !r.ServesPorts() {
		return
	}
	if err := r.connect(ctx, c); err != nil && ctx.Err() == nil {
		r.cfg.Log.Warn("connect job port", "id", c.Job, "attempt", c.Attempt, "port", c.Port, "err", err)
	}
}

func (r *Reconciler) connect(ctx context.Context, c Connection) error {
	dctx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	// First, so that the client learns at once if the port cannot be reached.
	s := r.cfg.Results
	tunnel, err := portfwd.OpenTunnel(dctx, r.tunnels, nodeURL(s.Controller, s.Name)+"/connections/"+strconv.FormatInt(c.ID, 10), s.Token)
	if err != nil {
		return err
	}
	defer tunnel.Close()
	addr, err := r.portAddr(dctx, c)
	if err != nil {
		return err
	}
	port, err := portfwd.DialTCP(dctx, addr)
	if err != nil {
		return err
	}
	defer port.Close()
	stop := context.AfterFunc(ctx, func() { tunnel.Close(); port.Close() })
	defer stop()
	portfwd.Join(tunnel, port)
	return nil
}

// portAddr returns the host address of a job's port. A node that just
// restarted has to look it up first.
func (r *Reconciler) portAddr(ctx context.Context, c Connection) (string, error) {
	r.mu.Lock()
	u := r.runners[c.Job]
	r.mu.Unlock()
	if u == nil || u.job.Attempt != c.Attempt {
		return "", errors.New("the job is not on this node")
	}
	select {
	case <-u.published:
	case <-ctx.Done():
		return "", errors.New("the job's ports are not published")
	}
	addr, ok := u.addrs[c.Port]
	if !ok {
		return "", errors.New("the job has no such port")
	}
	return addr, nil
}

// openPorts finds the running container's published ports and waits until it
// passes its ready check, if it has not already. The result is nil, or the
// error that ends the attempt; there is none once ctx is done.
func (u *runner) openPorts(ctx context.Context) <-chan error {
	result := make(chan error, 1)
	wasReady := !u.st.ReadyAt.IsZero()
	go func() {
		addrs, err := node.PortAddrs(ctx, u.r.cfg.Exec, u.container(), u.job.Ports)
		if err == nil {
			u.addrs = addrs
			close(u.published)
			if c := u.job.Ready; c != nil && !wasReady {
				err = c.Wait(ctx, addrs[c.Port], node.ReadyInterval)
			}
		}
		if ctx.Err() == nil {
			result <- err
		}
	}()
	return result
}

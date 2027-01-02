package nodes

import (
	"crypto/subtle"
	"encoding/json"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/node"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// Node statuses reported by GET /api/nodes.
const (
	StatusOnline = "online" // reported within the node timeout
	StatusLost   = "lost"   // last report is older than the node timeout
	StatusNever  = "never"  // configured but never reported
)

// Handler serves PUT /nodes/{name} (node reports), GET /nodes/{name}/desired
// (the node's desired-state stream), /nodes/{name}/jobs/ (job logs,
// outputs and checkpoints, see JobFiles) and /nodes/{name}/connections/ (connections to job
// ports, see DialPort) and /nodes/{name}/gpu-memory/ (samples, see GPU), all with
// the per-node bearer token, and GET /api/nodes (the console's node list,
// unauthenticated like /api/queue).
type Handler struct {
	reg     *Registry
	tokens  map[string][]byte // configured node name -> token; see tokenOf
	names   []string          // configured node names, sorted
	timeout time.Duration
	now     func() time.Time
	started time.Time // nodes had no chance to report before
	log     *slog.Logger
	mux     *http.ServeMux

	keepalive time.Duration
	closed    chan struct{} // closed by Close; ends every stream
	closeOnce sync.Once

	mu       sync.Mutex
	files    JobFiles
	linker   Linker
	path     func(name string) string
	streams  subscribers // open desired-state streams, woken by a new state
	watchers subscribers // WatchReports callers, woken by a report
	pending  map[int64]*pendingConn
	samples  map[int64]*pendingSample
	lastID   int64 // of a pendingConn or pendingSample
}

// NewHandler serves the nodes configured in cfg from reg. A node is lost when
// its last report is older than timeout.
func NewHandler(reg *Registry, cfg []types.NodeCfg, timeout time.Duration, log *slog.Logger) *Handler {
	if log == nil {
		log = slog.Default()
	}
	h := &Handler{
		reg: reg, tokens: make(map[string][]byte, len(cfg)), timeout: timeout, now: time.Now, started: time.Now(), log: log,
		keepalive: streamKeepalive, closed: make(chan struct{}), streams: subscribers{}, watchers: subscribers{},
		// Never an ID from before a restart, which a node may still answer.
		pending: make(map[int64]*pendingConn), samples: make(map[int64]*pendingSample), lastID: time.Now().UnixNano(),
	}
	for _, n := range cfg {
		h.tokens[n.Name] = []byte(n.Token)
		h.names = append(h.names, n.Name)
	}
	slices.Sort(h.names)
	h.mux = http.NewServeMux()
	h.mux.HandleFunc("PUT /nodes/{name}", h.handleReport)
	h.mux.HandleFunc("GET /nodes/{name}/desired", h.handleDesired)
	h.mux.HandleFunc("GET /nodes/{name}/jobs/{id}/{attempt}/logs", h.handleLogSize)
	h.mux.HandleFunc("POST /nodes/{name}/jobs/{id}/{attempt}/logs", h.handleLogs)
	h.mux.HandleFunc("PUT /nodes/{name}/jobs/{id}/{attempt}/outputs", h.handlePutFiles)
	h.mux.HandleFunc("PUT /nodes/{name}/jobs/{id}/{attempt}/checkpoint", h.handlePutFiles)
	h.mux.HandleFunc("GET /nodes/{name}/jobs/{id}/{attempt}/outputs", h.handleGetFiles)
	h.mux.HandleFunc("GET /nodes/{name}/jobs/{id}/{attempt}/checkpoint", h.handleGetFiles)
	h.mux.HandleFunc("GET /nodes/{name}/connections/{id}", h.handleConnection)
	h.mux.HandleFunc("GET /nodes/{name}/links/{digest}", h.handleLink)
	h.mux.HandleFunc("PUT /nodes/{name}/gpu-memory/{id}", h.handleSample)
	h.mux.HandleFunc("GET /api/nodes", h.handleList)
	return h
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) { h.mux.ServeHTTP(w, r) }

// HeartbeatInterval is how often nodes are asked to report: a third of the
// node timeout, at least one second.
func (h *Handler) HeartbeatInterval() time.Duration {
	return max(time.Second, (h.timeout / 3).Truncate(time.Second))
}

// tokenOf returns the token of the node called name, nil if there is no such
// node.
func (h *Handler) tokenOf(name string) ([]byte, error) {
	if _, rented := jobOf(name); rented {
		return h.reg.rentedToken(name)
	}
	return h.tokens[name], nil
}

func sameToken(token string, want []byte) bool {
	return want != nil && subtle.ConstantTimeCompare([]byte(token), want) == 1
}

func bearer(r *http.Request) string {
	token, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	return strings.TrimSpace(token)
}

// check returns the error to refuse r with unless it carries name's node
// token, else code 0. Unknown names and wrong tokens are indistinguishable to
// the caller.
func (h *Handler) check(name string, r *http.Request) (code int, msg string) {
	want, err := h.tokenOf(name)
	switch {
	case err != nil: // not 401, which a node takes as final
		h.log.Error("look up node token", "node", name, "err", err)
		return http.StatusInternalServerError, "look up node token"
	case !sameToken(bearer(r), want):
		return http.StatusUnauthorized, "unknown node or wrong node token"
	}
	return 0, ""
}

func (h *Handler) handleReport(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if code, msg := h.check(name, r); code != 0 {
		writeError(w, code, msg)
		return
	}
	var rep Report
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&rep); err != nil {
		writeError(w, http.StatusBadRequest, "decode node report: "+err.Error())
		return
	}
	now := h.now()
	prev, existed, err := h.reg.Upsert(name, rep, now)
	if err != nil {
		h.log.Error("store node report", "node", name, "err", err)
		writeError(w, http.StatusInternalServerError, "store node report: "+err.Error())
		return
	}
	h.wake(h.watchers, name)
	if rep.Unavailable != prev.Unavailable {
		if rep.Unavailable != "" {
			h.log.Info("node unavailable", "node", name, "reason", rep.Unavailable)
		} else {
			h.log.Info("node available", "node", name)
		}
	}
	attrs := []any{"node", name, "hostname", rep.Hostname, "version", rep.Version, "gpus", len(rep.GPUs)}
	switch {
	case !existed:
		h.log.Info("node registered", attrs...)
	case h.status(prev, now) == StatusLost:
		h.log.Info("node back", append(attrs, "away", now.Sub(prev.LastSeen).Round(time.Second))...)
	}
	if rep.ProbeError != "" && (!existed || prev.ProbeError != rep.ProbeError) {
		h.log.Warn("node GPU probe failed", "node", name, "err", rep.ProbeError)
	}
	writeJSON(w, http.StatusOK, map[string]int{"heartbeat_s": int(h.HeartbeatInterval() / time.Second)})
}

// NodeStatus is one entry of GET /api/nodes.
type NodeStatus struct {
	Record
	Status string `json:"status"`
	// StreamOpen reports whether the node holds its desired-state stream. A
	// node can be online without it, but then gets no new work.
	StreamOpen bool `json:"stream_open"`
	// Iroh is "direct" or "relay" while the node is connected over iroh.
	Iroh string `json:"iroh,omitempty"`
}

// SetPath tells the node list how a node is connected over iroh.
func (h *Handler) SetPath(path func(name string) string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.path = path
}

func (h *Handler) handleList(w http.ResponseWriter, r *http.Request) {
	recs, err := h.reg.List()
	if err != nil {
		h.log.Error("list nodes", "err", err)
		writeError(w, http.StatusInternalServerError, "list nodes: "+err.Error())
		return
	}
	stored := make(map[string]Record, len(recs))
	for _, rec := range recs {
		stored[rec.Name] = rec
	}
	rented, err := h.reg.Rented()
	if err != nil {
		h.log.Error("list rented nodes", "err", err)
		writeError(w, http.StatusInternalServerError, "list rented nodes: "+err.Error())
		return
	}
	h.mu.Lock()
	path := h.path
	h.mu.Unlock()
	now := h.now()
	out := make([]NodeStatus, 0, len(h.names)+len(rented))
	for _, name := range slices.Concat(h.names, rented) {
		rec, ok := stored[name]
		if !ok {
			rec = Record{Name: name, Report: Report{GPUs: []node.GPUInfo{}, Caches: []string{}, Jobs: []JobStatus{}}}
		}
		st := NodeStatus{Record: rec, Status: h.status(rec, now), StreamOpen: h.streaming(name)}
		if path != nil {
			st.Iroh = path(name)
		}
		out = append(out, st)
	}
	writeJSON(w, http.StatusOK, map[string][]NodeStatus{"nodes": out})
}

func (h *Handler) status(rec Record, now time.Time) string {
	switch {
	case rec.LastSeen.IsZero():
		return StatusNever
	case now.Sub(rec.LastSeen) > h.timeout:
		return StatusLost
	default:
		return StatusOnline
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

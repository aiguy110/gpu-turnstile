package nodes

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/node"
)

// streamKeepalive is how often an idle desired-state stream carries a
// comment. Watcher treats a stream silent for watchIdle as dead.
const streamKeepalive = 15 * time.Second

// Desired is everything a node should be running. It is always complete, never
// a delta: a job that is absent must not run. Revision grows by one with every
// change.
type Desired struct {
	Revision int64        `json:"revision"`
	Jobs     []DesiredJob `json:"jobs"`
}

// DesiredJob is one job attempt a node should have. It names nothing on the
// controller's disk: host directories are the node's own. The node runs an
// attempt once; what it runs is fixed by the first snapshot that has it, and
// only Stop and StopGraceS may change after that.
type DesiredJob struct {
	ID      string `json:"id"`
	Attempt int    `json:"attempt"`
	Image   string `json:"image,omitempty"`
	// Command, when set, replaces the image's ENTRYPOINT and CMD.
	Command []string          `json:"command,omitempty"`
	Env     map[string]string `json:"env,omitempty"`
	Labels  map[string]string `json:"labels,omitempty"`
	CPU     float64           `json:"cpu,omitempty"`    // 0 = unlimited
	MemMB   int               `json:"mem_mb,omitempty"` // 0 = unlimited
	// VRAMLimitMB kills the job when it uses more GPU memory; 0 = unlimited.
	VRAMLimitMB int `json:"vram_limit_mb,omitempty"`
	// Dirs are writable directories of the job's own, kept across its attempts
	// and deleted when the job leaves the desired state. Those under
	// OutputsDir are sent to the controller when an attempt ends, and by a
	// volatile node also CheckpointDir.
	Dirs []JobDir `json:"dirs,omitempty"`
	// Restore has the node fetch the contents of the outputs and checkpoint
	// directories from the controller before the container starts.
	Restore bool       `json:"restore,omitempty"`
	Caches  []JobCache `json:"caches,omitempty"`
	// Inputs are files the node fetches from the controller's blob store.
	Inputs []JobInput `json:"inputs,omitempty"`
	// Ports are published on the node's loopback interface and reached through
	// Handler.DialPort.
	Ports []node.Port `json:"ports,omitempty"`
	// Ready sets JobStatus.ReadyAt when it first passes; without it the job is
	// ready once its ports are published.
	Ready *node.ReadyCheck `json:"ready,omitempty"`
	// MaxS is the deadline in seconds from container start. The node enforces
	// it, also while the controller is away.
	MaxS int `json:"max_s,omitempty"`
	// StopGraceS is the SIGTERM-to-SIGKILL grace; 0 kills at once.
	StopGraceS int `json:"stop_grace_s,omitempty"`
	// Stop ends the attempt for good but keeps its container, and so its logs.
	// Dropping the job from the desired state also removes the container.
	Stop bool `json:"stop,omitempty"`
}

func (j DesiredJob) grace() time.Duration { return time.Duration(j.StopGraceS) * time.Second }

// JobDir is a directory of the job, called Name on the node, mounted at
// Container.
type JobDir struct {
	Name      string `json:"name"`
	Container string `json:"container"`
}

// JobCache mounts the node's shared cache Name at Container.
type JobCache struct {
	Name      string `json:"name"`
	Container string `json:"container"`
	ReadOnly  bool   `json:"read_only,omitempty"`
}

// JobInput mounts the blob Digest read-only as the file Container.
type JobInput struct {
	Digest    string `json:"digest"`
	Container string `json:"container"`
	// Source is set on a blob that the node fetches not from the controller
	// but from where a link of the controller's points (Handler.SetLinker);
	// Size is then the blob's.
	Source string `json:"source,omitempty"`
	Size   int64  `json:"size,omitempty"`
}

// Desired returns name's desired state; revision 0 without jobs when none was
// ever set.
func (r *Registry) Desired(name string) (Desired, error) {
	return scanDesired(r.db.QueryRow(selectDesired, name))
}

// EditDesired applies edit to name's desired jobs and reports whether that
// changed anything. They are persisted so a restarted controller sends nodes
// the same state instead of an empty one, which would stop their jobs.
func (r *Registry) EditDesired(name string, edit func([]DesiredJob) []DesiredJob) (d Desired, changed bool, err error) {
	tx, err := r.db.Begin()
	if err != nil {
		return d, false, err
	}
	defer tx.Rollback()
	d, err = scanDesired(tx.QueryRow(selectDesired, name))
	if err != nil {
		return d, false, err
	}
	prev, err := json.Marshal(d.Jobs)
	if err != nil {
		return d, false, err
	}
	jobs := edit(d.Jobs)
	if jobs == nil {
		jobs = []DesiredJob{}
	}
	next, err := json.Marshal(jobs)
	if err != nil {
		return d, false, err
	}
	if string(prev) == string(next) {
		return d, false, nil
	}
	d = Desired{Revision: d.Revision + 1, Jobs: jobs}
	_, err = tx.Exec(`INSERT INTO desired (name,revision,jobs) VALUES (?,?,?)
		ON CONFLICT(name) DO UPDATE SET revision=excluded.revision, jobs=excluded.jobs`,
		name, d.Revision, string(next))
	if err != nil {
		return d, false, err
	}
	return d, true, tx.Commit()
}

const selectDesired = `SELECT revision,jobs FROM desired WHERE name = ?`

func scanDesired(row *sql.Row) (Desired, error) {
	d := Desired{Jobs: []DesiredJob{}}
	var jobs string
	err := row.Scan(&d.Revision, &jobs)
	if errors.Is(err, sql.ErrNoRows) {
		return d, nil
	}
	if err != nil {
		return d, err
	}
	return d, json.Unmarshal([]byte(jobs), &d.Jobs)
}

// editDesired changes what the node called name should be running, sends
// it to the node if it is connected, and returns its revision.
func (h *Handler) editDesired(name string, edit func([]DesiredJob) []DesiredJob) (revision int64, err error) {
	if token, err := h.tokenOf(name); err != nil {
		return 0, err
	} else if token == nil {
		return 0, ErrNodeLost
	}
	d, changed, err := h.reg.EditDesired(name, edit)
	if err == nil && changed {
		h.wake(h.streams, name)
	}
	return d.Revision, err
}

// Close ends every desired-state stream; they never end by themselves, so
// http.Server.Shutdown would wait for them until its deadline.
func (h *Handler) Close() { h.closeOnce.Do(func() { close(h.closed) }) }

// subscribers holds wake channels by node name, guarded by Handler.mu.
type subscribers map[string]map[chan struct{}]struct{}

func (h *Handler) subscribe(to subscribers, name string) (wake chan struct{}, unsubscribe func()) {
	wake = make(chan struct{}, 1)
	h.mu.Lock()
	defer h.mu.Unlock()
	if to[name] == nil {
		to[name] = make(map[chan struct{}]struct{})
	}
	to[name][wake] = struct{}{}
	return wake, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		delete(to[name], wake)
	}
}

func (h *Handler) wake(who subscribers, name string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for ch := range who[name] {
		notify(ch)
	}
}

func (h *Handler) streaming(name string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.streams[name]) > 0
}

// handleDesired streams name's desired state: a full snapshot on connect,
// whatever Last-Event-ID says, and another after every change. In between it
// carries requests for connections to job ports and for GPU memory samples.
func (h *Handler) handleDesired(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if code, msg := h.check(name, r); code != 0 {
		writeError(w, code, msg)
		return
	}
	// Subscribe before the first read so no change falls between the two.
	wake, unsubscribe := h.subscribe(h.streams, name)
	defer unsubscribe()
	d, err := h.reg.Desired(name)
	if err != nil {
		h.log.Error("read desired state", "node", name, "err", err)
		writeError(w, http.StatusInternalServerError, "read desired state: "+err.Error())
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	rc := http.NewResponseController(w)
	event := func(kind string, v any) error {
		data, err := json.Marshal(v)
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", kind, data); err != nil {
			return err
		}
		return rc.Flush()
	}
	send := func(d Desired) error {
		if _, err := fmt.Fprintf(w, "id: %d\n", d.Revision); err != nil {
			return err
		}
		return event("desired", d)
	}
	var lastConn, lastSample int64
	sendRequests := func() error {
		for _, c := range h.pendingAfter(name, lastConn) {
			if err := event("connect", c); err != nil {
				return err
			}
			lastConn = c.ID
		}
		if id := h.samplesAfter(name, lastSample); id != 0 {
			lastSample = id
			return event("gpu_memory", sampleRequest{ID: id})
		}
		return nil
	}
	h.log.Info("node stream open", "node", name, "revision", d.Revision, "node_had", r.Header.Get("Last-Event-ID"))
	defer h.log.Info("node stream closed", "node", name)
	if send(d) != nil || sendRequests() != nil {
		return
	}
	last := d.Revision
	keepalive := time.NewTicker(h.keepalive)
	defer keepalive.Stop()
	for {
		select {
		case <-wake:
			if code, _ := h.check(name, r); code != 0 || sendRequests() != nil {
				return // a rented node can be removed
			}
			d, err := h.reg.Desired(name)
			if err != nil {
				// Ending the stream makes the node reconnect and read again.
				h.log.Error("read desired state", "node", name, "err", err)
				return
			}
			if d.Revision == last {
				continue // the connect snapshot already had this change
			}
			if send(d) != nil {
				return
			}
			last = d.Revision
		case <-keepalive.C:
			if code, _ := h.check(name, r); code != 0 {
				return
			}
			if _, err := fmt.Fprint(w, ": keepalive\n\n"); err != nil || rc.Flush() != nil {
				return
			}
		case <-h.closed:
			return
		case <-r.Context().Done():
			return
		}
	}
}

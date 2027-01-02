// Package nodes is cluster node registration (ROADMAP M3): the controller's
// registry of worker nodes and their GPU inventory, its HTTP endpoints, and
// the agent loop a node runs to report to the controller.
//
// Protocol: a node PUTs a Report to /nodes/{name} with its per-node bearer
// token from the controller config and repeats it every heartbeat_s seconds
// from the reply. A node whose last report is older than the configured node
// timeout is lost. The node also holds GET /nodes/{name}/desired open, an SSE
// stream of its full desired state (Desired); that stream says nothing about
// liveness. A Reconciler on the node converges its containers to that state,
// and the next Report, sent at once, carries each job's JobStatus back. Job
// logs and outputs go to the controller in requests of their own (Results), and
// so do connections to job ports (Connection) and GPU memory samples
// (Handler.GPU), which the stream asks for.
// The job manager decides what each node runs, through Handler.SetJob.
package nodes

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	_ "modernc.org/sqlite"

	"github.com/aiguy110/gpu-turnstile/internal/node"
)

// Report is what a node sends on every heartbeat. GPUs is empty and
// ProbeError set when the node's inventory probe failed; both empty means a
// node without GPUs.
type Report struct {
	Hostname   string         `json:"hostname"`
	Version    string         `json:"version"`
	GPUs       []node.GPUInfo `json:"gpus"`
	ProbeError string         `json:"probe_error"`
	// Runtime is the node's container runtime; empty when the node does not
	// run jobs.
	Runtime string `json:"runtime"`
	// Caches names the shared caches jobs can mount on the node.
	Caches []string `json:"caches"`
	// DiskFreeMB is the free space for job output on the node.
	DiskFreeMB int `json:"disk_free_mb"`
	// Inputs is set by a node that can run jobs with inputs; an older one
	// would run them without.
	Inputs bool `json:"inputs"`
	// Ports is set by a node that can run jobs with ports.
	Ports bool `json:"ports"`
	// SharesGPU is set by a node that answers requests for GPU memory samples,
	// so that jobs can run side by side on it.
	SharesGPU bool `json:"shares_gpu"`
	// Volatile is set by a node that may sleep, run on battery or vanish. It
	// gets only jobs that tolerate that, and sends their checkpoints back.
	Volatile bool `json:"volatile"`
	// Unavailable is why a volatile node can have no jobs now, e.g. OnBattery.
	Unavailable string `json:"unavailable"`
	// DesiredRevision is the newest desired state the node has acted on: a job
	// of that revision missing from Jobs is not on the node.
	DesiredRevision int64       `json:"desired_revision"`
	Jobs            []JobStatus `json:"jobs"`
}

// Record is a node's last report with when it was first and last seen.
type Record struct {
	Name string `json:"name"`
	Report
	FirstSeen time.Time `json:"first_seen,omitzero"`
	LastSeen  time.Time `json:"last_seen,omitzero"`
}

// Registry persists node records in SQLite.
type Registry struct {
	db *sql.DB
}

// Open opens (creating if needed) the registry database at path.
func Open(path string) (*Registry, error) {
	dsn := path + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, err
	}
	const schema = `
CREATE TABLE IF NOT EXISTS nodes (
  name        TEXT PRIMARY KEY,
  hostname    TEXT NOT NULL,
  version     TEXT NOT NULL,
  gpus        TEXT NOT NULL,
  probe_error TEXT NOT NULL,
  first_seen  INTEGER NOT NULL,
  last_seen   INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS desired (
  name     TEXT PRIMARY KEY,
  revision INTEGER NOT NULL,
  jobs     TEXT NOT NULL
);`
	if _, err := db.Exec(schema + keysSchema + rentedSchema); err != nil {
		db.Close()
		return nil, err
	}
	// Added with the node reconciler.
	for _, col := range []struct{ name, def string }{
		{"runtime", `TEXT NOT NULL DEFAULT ''`},
		{"desired_revision", `INTEGER NOT NULL DEFAULT 0`},
		{"jobs", `TEXT NOT NULL DEFAULT '[]'`},
		// Added with remote placement.
		{"caches", `TEXT NOT NULL DEFAULT '[]'`},
		{"disk_free_mb", `INTEGER NOT NULL DEFAULT 0`},
		// Added with the blob store.
		{"inputs", `INTEGER NOT NULL DEFAULT 0`},
		// Added with services on nodes.
		{"ports", `INTEGER NOT NULL DEFAULT 0`},
		// Added with GPU sharing on nodes.
		{"shares_gpu", `INTEGER NOT NULL DEFAULT 0`},
		// Added with volatile nodes.
		{"volatile", `INTEGER NOT NULL DEFAULT 0`},
		{"unavailable", `TEXT NOT NULL DEFAULT ''`},
	} {
		var has int
		err := db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('nodes') WHERE name = ?`, col.name).Scan(&has)
		if err == nil && has == 0 {
			_, err = db.Exec(`ALTER TABLE nodes ADD COLUMN ` + col.name + ` ` + col.def)
		}
		if err != nil {
			db.Close()
			return nil, fmt.Errorf("migrate node db: %w", err)
		}
	}
	return &Registry{db: db}, nil
}

func (r *Registry) Close() error { return r.db.Close() }

// Upsert stores rep as name's latest report seen at now, keeping first_seen.
// It returns the previous record, if any.
func (r *Registry) Upsert(name string, rep Report, now time.Time) (prev Record, existed bool, err error) {
	if rep.GPUs == nil {
		rep.GPUs = []node.GPUInfo{}
	}
	gpus, err := json.Marshal(rep.GPUs)
	if err != nil {
		return prev, false, err
	}
	if rep.Jobs == nil {
		rep.Jobs = []JobStatus{}
	}
	jobs, err := json.Marshal(rep.Jobs)
	if err != nil {
		return prev, false, err
	}
	if rep.Caches == nil {
		rep.Caches = []string{}
	}
	caches, err := json.Marshal(rep.Caches)
	if err != nil {
		return prev, false, err
	}
	tx, err := r.db.Begin()
	if err != nil {
		return prev, false, err
	}
	defer tx.Rollback()
	prev, err = scanRecord(tx.QueryRow(`SELECT `+columns+` FROM nodes WHERE name = ?`, name))
	switch {
	case errors.Is(err, sql.ErrNoRows):
	case err != nil:
		return prev, false, err
	default:
		existed = true
	}
	_, err = tx.Exec(`INSERT INTO nodes (`+columns+`)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
		ON CONFLICT(name) DO UPDATE SET hostname=excluded.hostname, version=excluded.version,
		  gpus=excluded.gpus, probe_error=excluded.probe_error, last_seen=excluded.last_seen,
		  runtime=excluded.runtime, desired_revision=excluded.desired_revision, jobs=excluded.jobs,
		  caches=excluded.caches, disk_free_mb=excluded.disk_free_mb, inputs=excluded.inputs, ports=excluded.ports,
		  shares_gpu=excluded.shares_gpu, volatile=excluded.volatile, unavailable=excluded.unavailable`,
		name, rep.Hostname, rep.Version, string(gpus), rep.ProbeError, now.UnixNano(), now.UnixNano(),
		rep.Runtime, rep.DesiredRevision, string(jobs), string(caches), rep.DiskFreeMB, rep.Inputs, rep.Ports, rep.SharesGPU, rep.Volatile, rep.Unavailable)
	if err != nil {
		return prev, false, err
	}
	return prev, existed, tx.Commit()
}

// Get returns name's record; ok is false when it never reported.
func (r *Registry) Get(name string) (rec Record, ok bool, err error) {
	rec, err = scanRecord(r.db.QueryRow(`SELECT `+columns+` FROM nodes WHERE name = ?`, name))
	if errors.Is(err, sql.ErrNoRows) {
		return Record{}, false, nil
	}
	return rec, err == nil, err
}

// List returns every stored record, sorted by name.
func (r *Registry) List() ([]Record, error) {
	rows, err := r.db.Query(`SELECT ` + columns + ` FROM nodes ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Record
	for rows.Next() {
		rec, err := scanRecord(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

const columns = `name,hostname,version,gpus,probe_error,first_seen,last_seen,runtime,desired_revision,jobs,caches,disk_free_mb,inputs,ports,shares_gpu,volatile,unavailable`

func scanRecord(row interface{ Scan(...any) error }) (Record, error) {
	var rec Record
	var gpus, jobs, caches string
	var first, last int64
	if err := row.Scan(&rec.Name, &rec.Hostname, &rec.Version, &gpus, &rec.ProbeError, &first, &last,
		&rec.Runtime, &rec.DesiredRevision, &jobs, &caches, &rec.DiskFreeMB, &rec.Inputs, &rec.Ports, &rec.SharesGPU, &rec.Volatile, &rec.Unavailable); err != nil {
		return Record{}, err
	}
	if err := json.Unmarshal([]byte(jobs), &rec.Jobs); err != nil {
		return Record{}, err
	}
	if err := json.Unmarshal([]byte(caches), &rec.Caches); err != nil {
		return Record{}, err
	}
	if err := json.Unmarshal([]byte(gpus), &rec.GPUs); err != nil {
		return Record{}, err
	}
	rec.FirstSeen = time.Unix(0, first)
	rec.LastSeen = time.Unix(0, last)
	return rec, nil
}

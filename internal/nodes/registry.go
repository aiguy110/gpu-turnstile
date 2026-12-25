// Package nodes is cluster node registration (ROADMAP M3): the controller's
// registry of worker nodes and their GPU inventory, its HTTP endpoints, and
// the agent loop a node runs to report to the controller.
//
// Protocol: a node PUTs a Report to /nodes/{name} with its per-node bearer
// token from the controller config and repeats it every heartbeat_s seconds
// from the reply. A node whose last report is older than the configured node
// timeout is lost. The node also holds GET /nodes/{name}/desired open, an SSE
// stream of its full desired state (Desired); that stream says nothing about
// liveness. Nothing is scheduled on nodes yet, so the desired state is empty.
package nodes

import (
	"database/sql"
	"encoding/json"
	"errors"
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
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, err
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
	_, err = tx.Exec(`INSERT INTO nodes (name,hostname,version,gpus,probe_error,first_seen,last_seen)
		VALUES (?,?,?,?,?,?,?)
		ON CONFLICT(name) DO UPDATE SET hostname=excluded.hostname, version=excluded.version,
		  gpus=excluded.gpus, probe_error=excluded.probe_error, last_seen=excluded.last_seen`,
		name, rep.Hostname, rep.Version, string(gpus), rep.ProbeError, now.UnixNano(), now.UnixNano())
	if err != nil {
		return prev, false, err
	}
	return prev, existed, tx.Commit()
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

const columns = `name,hostname,version,gpus,probe_error,first_seen,last_seen`

func scanRecord(row interface{ Scan(...any) error }) (Record, error) {
	var rec Record
	var gpus string
	var first, last int64
	if err := row.Scan(&rec.Name, &rec.Hostname, &rec.Version, &gpus, &rec.ProbeError, &first, &last); err != nil {
		return Record{}, err
	}
	if err := json.Unmarshal([]byte(gpus), &rec.GPUs); err != nil {
		return Record{}, err
	}
	rec.FirstSeen = time.Unix(0, first)
	rec.LastSeen = time.Unix(0, last)
	return rec, nil
}

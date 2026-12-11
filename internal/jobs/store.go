package jobs

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	_ "modernc.org/sqlite"

	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// State is a job's lifecycle position.
type State string

const (
	// StatePending: accepted; the image is being pulled and pinned.
	StatePending State = "pending"
	// StateQueued: waiting in the GPU queue.
	StateQueued State = "queued"
	// StateRunning: the container is running and holds the GPU.
	StateRunning   State = "running"
	StateSucceeded State = "succeeded"
	StateFailed    State = "failed"
	StateCancelled State = "cancelled"
	// StateTimedOut: stopped at time.max_s.
	StateTimedOut State = "timed_out"
)

// Terminal reports whether the job has finished.
func (s State) Terminal() bool {
	switch s {
	case StateSucceeded, StateFailed, StateCancelled, StateTimedOut:
		return true
	}
	return false
}

// ReasonCode classifies why a job reached its terminal state, so clients can
// branch on it; Reason carries the human-readable detail.
type ReasonCode string

const (
	// ReasonExited: the container exited on its own; see ExitCode.
	ReasonExited ReasonCode = "exited"
	// ReasonMaxS: stopped at time.max_s.
	ReasonMaxS ReasonCode = "max_s"
	// ReasonCancelled: cancelled by its owner.
	ReasonCancelled ReasonCode = "cancelled"
	// ReasonVRAMExceeded: killed for using more GPU memory than
	// resources.vram_mb (plus the node's tolerance).
	ReasonVRAMExceeded ReasonCode = "vram_exceeded"
	// ReasonImage: the image could not be pulled or resolved.
	ReasonImage ReasonCode = "image"
	// ReasonStart: the container could not be created or started.
	ReasonStart ReasonCode = "start"
	// ReasonRuntime: the container runtime failed while the job ran, or the
	// container disappeared.
	ReasonRuntime ReasonCode = "runtime"
	// ReasonMaxWaitExceeded: on_miss is "fail" and the job had not started
	// within max_wait.
	ReasonMaxWaitExceeded ReasonCode = "max_wait_exceeded"
)

// Job is the durable record of one submitted job.
type Job struct {
	ID       string         `json:"id"`
	Owner    string         `json:"owner"`
	Priority types.Priority `json:"priority"`
	Spec     Spec           `json:"spec"`
	// ImageRef is the content-pinned image the container runs.
	ImageRef    string     `json:"image_ref,omitempty"`
	State       State      `json:"state"`
	ReasonCode  ReasonCode `json:"reason_code,omitempty"`
	Reason      string     `json:"reason,omitempty"`
	ExitCode    *int       `json:"exit_code,omitempty"`
	ContainerID string     `json:"container_id,omitempty"`
	// PeakVRAMMB is the most GPU memory the container was seen using
	// (sampled; includes the CUDA context).
	PeakVRAMMB int       `json:"peak_vram_mb,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
	StartedAt  time.Time `json:"started_at,omitzero"`
	// Deadline is StartedAt + time.max_s.
	Deadline   time.Time `json:"deadline,omitzero"`
	FinishedAt time.Time `json:"finished_at,omitzero"`
	// StartBy is CreatedAt + spec.max_wait (derived, not stored).
	StartBy time.Time `json:"start_by,omitzero"`
	// Queue is the job's place in the GPU queue while it waits (live, not
	// stored): position and est_start_at.
	Queue *types.TicketStatus `json:"queue,omitempty"`
}

func (j Job) startBy() time.Time {
	return j.CreatedAt.Add(time.Duration(j.Spec.MaxWait) * time.Second)
}

// Event is one entry in a job's event log. The terminal event carries the
// job's ReasonCode.
type Event struct {
	Seq        int64      `json:"seq"`
	JobID      string     `json:"job_id"`
	At         time.Time  `json:"at"`
	State      State      `json:"state"`
	ReasonCode ReasonCode `json:"reason_code,omitempty"`
	Message    string     `json:"message,omitempty"`
}

// Store persists jobs and their events. The controller is its only writer.
// It is an interface so a replicated store can replace SQLite later.
type Store interface {
	// Create inserts j unless the owner already has a job with the same
	// non-empty idempotency key; then it returns that job and created=false.
	Create(j Job) (stored Job, created bool, err error)
	Get(id string) (Job, bool, error)
	// List returns the most recent jobs, newest first.
	List(limit int) ([]Job, error)
	Update(j Job) error
	AppendEvent(e Event) (Event, error)
	// Events returns the job's events with Seq > after, oldest first.
	Events(jobID string, after int64) ([]Event, error)
	// Unfinished returns every job not in a terminal state, oldest first.
	Unfinished() ([]Job, error)
	Close() error
}

// SQLite is the Store on a local SQLite database (pure-Go driver).
type SQLite struct {
	db *sql.DB
}

var _ Store = (*SQLite)(nil)

// OpenSQLite opens (creating if needed) the job database at path.
func OpenSQLite(path string) (*SQLite, error) {
	dsn := "file:" + path + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	const schema = `
CREATE TABLE IF NOT EXISTS jobs (
  id         TEXT PRIMARY KEY,
  owner      TEXT NOT NULL,
  idem_key   TEXT NOT NULL,
  state      TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  data       TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS jobs_idem ON jobs(owner, idem_key) WHERE idem_key != '';
CREATE INDEX IF NOT EXISTS jobs_created ON jobs(created_at);
CREATE TABLE IF NOT EXISTS job_events (
  seq     INTEGER PRIMARY KEY AUTOINCREMENT,
  job_id  TEXT NOT NULL,
  at      INTEGER NOT NULL,
  state   TEXT NOT NULL,
  message TEXT NOT NULL,
  reason_code TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS job_events_job ON job_events(job_id, seq);
`
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, fmt.Errorf("migrate job db: %w", err)
	}
	// Databases created before reason codes lack the column.
	var hasReason int
	if err := db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('job_events') WHERE name = 'reason_code'`).Scan(&hasReason); err != nil {
		db.Close()
		return nil, fmt.Errorf("migrate job db: %w", err)
	}
	if hasReason == 0 {
		if _, err := db.Exec(`ALTER TABLE job_events ADD COLUMN reason_code TEXT NOT NULL DEFAULT ''`); err != nil {
			db.Close()
			return nil, fmt.Errorf("migrate job db: %w", err)
		}
	}
	return &SQLite{db: db}, nil
}

func (s *SQLite) Close() error { return s.db.Close() }

func (s *SQLite) Create(j Job) (Job, bool, error) {
	data, err := json.Marshal(j)
	if err != nil {
		return Job{}, false, err
	}
	tx, err := s.db.Begin()
	if err != nil {
		return Job{}, false, err
	}
	defer tx.Rollback()
	if key := j.Spec.IdempotencyKey; key != "" {
		var existing string
		err := tx.QueryRow(`SELECT data FROM jobs WHERE owner = ? AND idem_key = ?`, j.Owner, key).Scan(&existing)
		switch {
		case err == nil:
			var prior Job
			if err := json.Unmarshal([]byte(existing), &prior); err != nil {
				return Job{}, false, err
			}
			return prior, false, nil
		case !errors.Is(err, sql.ErrNoRows):
			return Job{}, false, err
		}
	}
	if _, err := tx.Exec(`INSERT INTO jobs (id, owner, idem_key, state, created_at, data) VALUES (?, ?, ?, ?, ?, ?)`,
		j.ID, j.Owner, j.Spec.IdempotencyKey, string(j.State), j.CreatedAt.UnixNano(), string(data)); err != nil {
		return Job{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return Job{}, false, err
	}
	return j, true, nil
}

func (s *SQLite) Get(id string) (Job, bool, error) {
	var data string
	err := s.db.QueryRow(`SELECT data FROM jobs WHERE id = ?`, id).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return Job{}, false, nil
	}
	if err != nil {
		return Job{}, false, err
	}
	var j Job
	if err := json.Unmarshal([]byte(data), &j); err != nil {
		return Job{}, false, err
	}
	return j, true, nil
}

func (s *SQLite) List(limit int) ([]Job, error) {
	return s.query(`SELECT data FROM jobs ORDER BY created_at DESC LIMIT ?`, limit)
}

func (s *SQLite) Unfinished() ([]Job, error) {
	return s.query(`SELECT data FROM jobs WHERE state IN (?, ?, ?) ORDER BY created_at`,
		string(StatePending), string(StateQueued), string(StateRunning))
}

func (s *SQLite) query(q string, args ...any) ([]Job, error) {
	rows, err := s.db.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Job
	for rows.Next() {
		var data string
		if err := rows.Scan(&data); err != nil {
			return nil, err
		}
		var j Job
		if err := json.Unmarshal([]byte(data), &j); err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, rows.Err()
}

func (s *SQLite) Update(j Job) error {
	data, err := json.Marshal(j)
	if err != nil {
		return err
	}
	res, err := s.db.Exec(`UPDATE jobs SET state = ?, data = ? WHERE id = ?`, string(j.State), string(data), j.ID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return fmt.Errorf("job %s not found", j.ID)
	}
	return nil
}

func (s *SQLite) AppendEvent(e Event) (Event, error) {
	res, err := s.db.Exec(`INSERT INTO job_events (job_id, at, state, message, reason_code) VALUES (?, ?, ?, ?, ?)`,
		e.JobID, e.At.UnixNano(), string(e.State), e.Message, string(e.ReasonCode))
	if err != nil {
		return Event{}, err
	}
	e.Seq, err = res.LastInsertId()
	return e, err
}

func (s *SQLite) Events(jobID string, after int64) ([]Event, error) {
	rows, err := s.db.Query(`SELECT seq, at, state, message, reason_code FROM job_events WHERE job_id = ? AND seq > ? ORDER BY seq`, jobID, after)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Event
	for rows.Next() {
		e := Event{JobID: jobID}
		var at int64
		var state, code string
		if err := rows.Scan(&e.Seq, &at, &state, &e.Message, &code); err != nil {
			return nil, err
		}
		e.At = time.Unix(0, at).UTC()
		e.State = State(state)
		e.ReasonCode = ReasonCode(code)
		out = append(out, e)
	}
	return out, rows.Err()
}
